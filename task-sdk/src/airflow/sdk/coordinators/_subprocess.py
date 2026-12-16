#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Common subprocess coordinator scaffolding.

Coordinators that launch a subprocess and communicate with it over two TCP
sockets (``--comm`` and ``--logs``) — Java, native executables, and any
future runtime that follows the same wire convention — can subclass
:class:`SubprocessCoordinator` and reuse the resource-tracking, accept, and
draining machinery in this module rather than re-implementing it.
"""

from __future__ import annotations

import contextlib
import ipaddress
import itertools
import logging
import math
import os
import selectors
import signal
import socket
import stat
import subprocess
import time
from datetime import UTC, datetime
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any, ClassVar, NoReturn, TypeVar, cast

import attrs
import psutil
import structlog

from airflow.dag_processing.bundles.base import BundleVersionLock  # noqa: SDK002
from airflow.sdk._shared.module_loading import import_string
from airflow.sdk._shared.secrets_masker import redact
from airflow.sdk.api.client import ServerResponseError
from airflow.sdk.api.datamodels._generated import BundleInfo, TaskArgBinding, TaskInstanceState
from airflow.sdk.bases.xcom import (
    BaseXCom,
    XComCoordinate,
    build_loop_error,
    build_own_coordinate,
    is_legacy_xcom_backend,
    is_own_xcom,
    is_stored_through_backend,
)
from airflow.sdk.configuration import conf
from airflow.sdk.coordinators._dag_importer import find_claiming_importer
from airflow.sdk.coordinators._params import resolve_task_params
from airflow.sdk.coordinators._sidecar.client import SidecarClient
from airflow.sdk.coordinators._sidecar.comms import CUT_SHORT_ERROR, ReplyT, SidecarCall, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.jobs.assets import NormalizeAssetUriCall
from airflow.sdk.coordinators._sidecar.jobs.hooks import (
    BeforeStopping,
    OnStarting,
    OnTaskInstanceFailed,
    OnTaskInstanceRunning,
    OnTaskInstanceSkipped,
    OnTaskInstanceSuccess,
    SidecarHookCall,
    TaskInstanceHookCall,
)
from airflow.sdk.coordinators._sidecar.jobs.mapping import ResolveTaskArgs, should_resolve_bindings
from airflow.sdk.coordinators._sidecar.jobs.render import RenderedValues, RenderTemplateFieldsCall
from airflow.sdk.coordinators._sidecar.jobs.retry_policy import SidecarEvaluateRetryPolicy
from airflow.sdk.coordinators._sidecar.jobs.state_store import (
    AssetStateKey,
    ClearAssetBackend,
    DeleteAssetBackend,
    UnwrapAssetState,
    WrapAssetState,
    uses_state_store_backend,
)
from airflow.sdk.coordinators._sidecar.jobs.xcom import (
    LoadManyXCom,
    LoadXCom,
    PurgeXCom,
    StoreXCom,
    runs_in_sidecar,
)
from airflow.sdk.coordinators._sidecar.process import send_unless_exited
from airflow.sdk.coordinators._sidecar.task import build_task_sidecar_app, run_task_sidecar
from airflow.sdk.coordinators._task_callbacks import (
    ON_EXECUTE_CALLBACK,
    STATE_CALLBACK_TYPES,
    TaskReferenceRunner,
)
from airflow.sdk.definitions.mappedoperator import is_mappable_value
from airflow.sdk.exceptions import (
    AirflowConfigException,
    ErrorType,
    ParamValidationError,
    UnmappableXComTypePushed,
    XComForMappingNotPushed,
)
from airflow.sdk.execution_time.bundles import initialize_pinned_bundle
from airflow.sdk.execution_time.comms import (
    ArgBindingsFailed,
    AssetStateStoreResult,
    ClearAssetStateStoreByName,
    ClearAssetStateStoreByUri,
    DeleteAssetStateStoreByName,
    DeleteAssetStateStoreByUri,
    DeleteXCom,
    ErrorResponse,
    EvaluateRetryPolicy,
    GetAssetStateStoreByName,
    GetAssetStateStoreByUri,
    GetXCom,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    NormalizeAssetUris,
    NormalizedAssetUris,
    OKResponse,
    RenderedTemplateFieldsResult,
    RenderTemplateFields,
    ResolveArgBindings,
    RetryDecisionResult,
    RetryTask,
    SetAssetStateStoreByName,
    SetAssetStateStoreByUri,
    SetRenderedFields,
    SetXCom,
    SucceedTask,
    TaskStarted,
    TaskState,
    XComResult,
    XComSequenceIndexResult,
    XComSequenceSliceResult,
)
from airflow.sdk.execution_time.context import (
    _json_size_exceeds,
    _unwrap_external_ref,
    _validate_state_store_value,
)
from airflow.sdk.execution_time.coordinator import BaseCoordinator, CallbackLaunchError, TaskLaunchError
from airflow.sdk.execution_time.request_handlers import (
    handle_delete_xcom,
    handle_get_xcom,
    handle_get_xcom_sequence_item,
    handle_get_xcom_sequence_slice,
    handle_set_xcom,
)
from airflow.sdk.execution_time.schema import get_schema_version_migrator
from airflow.sdk.execution_time.supervisor import (
    MIN_HEARTBEAT_INTERVAL,
    SERVER_TERMINATED,
    TASK_OVERTIME_THRESHOLD,
    ActivitySubprocess,
    NeverRaised,
    ProcessTracker,
    RequestHandler,
    RequestResult,
    ResponseSent,
    forward_to_log,
    register_request_method,
    signal_process_tree,
)

if TYPE_CHECKING:
    import pathlib
    from collections.abc import Callable, Generator, Sequence
    from typing import Self

    from pydantic import BaseModel, JsonValue
    from structlog.typing import FilteringBoundLogger

    from airflow.dag_processing.bundles.base import BaseDagBundle  # noqa: SDK002
    from airflow.sdk.api.client import Client
    from airflow.sdk.api.datamodels._generated import TaskInstance, TIRunContext
    from airflow.sdk.bases.xcom import _OwnTaskInstance
    from airflow.sdk.execution_time.comms import LangSdkError, SetTaskStateStore
    from airflow.sdk.execution_time.coordinator import CallbackRequestLike
    from airflow.sdk.execution_time.supervisor import RequestResult

    Tracked = TypeVar("Tracked", socket.socket, subprocess.Popen)

log: FilteringBoundLogger = structlog.get_logger(logger_name="coordinators.subprocess")

# The most that the supervisor waits for a Python sidecar call it cannot service from its request loop,
# on top of the call's own ``timeout``.
_SIDECAR_CALL_TIMEOUT = 60.0
# The default ``xcom_key`` of ``BaseOperatorLink`` starts with this prefix.
_EXTRA_LINK_XCOM_KEY_PREFIX = "_link_"
# Seconds before the next signal of ``execution_timeout`` at which a pending retry policy call is cut short,
# so that the runtime can still send its final state.
_RETRY_CAP_MARGIN = 3.0
# The first supervisor schema version whose runtime knows the messages that start a callback.
_CALLBACK_SCHEMA_VERSION = "2027-02-28"

_GetAssetState = GetAssetStateStoreByName | GetAssetStateStoreByUri
_SetAssetState = SetAssetStateStoreByName | SetAssetStateStoreByUri
_DeleteAssetState = DeleteAssetStateStoreByName | DeleteAssetStateStoreByUri
_ClearAssetState = ClearAssetStateStoreByName | ClearAssetStateStoreByUri
_AssetStateRequest = _GetAssetState | _SetAssetState | _DeleteAssetState | _ClearAssetState


class _TaskStoppedError(Exception):
    """The task was stopped while the supervisor waited for a Python sidecar call, which may have failed."""

    def __init__(self, error: str | None) -> None:
        super().__init__(error)
        self.error = error


# The tail of each stream is kept: a runtime that fails to start reports why at the end.
_STARTUP_OUTPUT_LIMIT = 16384

# A runtime that keeps printing while it fails to connect is read no further than this, so it cannot
# hold up the failure.
_STARTUP_DRAIN_BUDGET = 1024 * 1024

_STARTUP_OUTPUT_TRUNCATED = f"[earlier output dropped, last {_STARTUP_OUTPUT_LIMIT} bytes]".encode()


def _start_server() -> socket.socket:
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.setblocking(True)
    server.listen(1)  # Just need to listen to the child process.
    return server


def _socket_address(value: tuple | str) -> tuple[str, int] | None:
    if not isinstance(value, tuple) or len(value) < 2:
        return None
    host, port = value[:2]
    host = str(host)
    # Canonicalize an IPv4 address that a dual-stack client embeds in IPv6 so it matches
    # the AF_INET supervisor socket's plain-IPv4 address in the ownership check below. A
    # dual-stack JVM's loopback connection is rendered in two different forms depending on
    # the platform, and both must collapse to plain "127.0.0.1":
    #   * IPv4-mapped     "::ffff:127.0.0.1" -> "127.0.0.1"  (Linux, via /proc/net/tcp6)
    #   * IPv4-compatible "::127.0.0.1"      -> "127.0.0.1"  (macOS, via psutil)
    # Otherwise the JVM's connection fails the check and every Java task is rejected with
    # "The runtime exited with 1 before connecting".
    try:
        parsed = ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        if isinstance(parsed, ipaddress.IPv6Address):
            if parsed.ipv4_mapped is not None:
                host = str(parsed.ipv4_mapped)
            elif 1 < int(parsed) <= 0xFFFFFFFF:
                # IPv4-compatible IPv6: ::/96 with the IPv4 in the low 32 bits. Exclude
                # "::" (unspecified) and "::1" (IPv6 loopback), which are not IPv4.
                host = str(ipaddress.IPv4Address(int(parsed)))
    return host, int(port)


def _connection_owned_by_process_tree(peer: tuple[str, int], local: tuple[str, int], pid: int) -> bool:
    """
    Return whether ``peer`` <-> ``local`` is an established connection in the child's process tree.

    The launched child may itself spawn the process that connects back to the
    supervisor — a JVM launcher, a shell wrapper, or any runtime that forks a
    worker — so the connecting peer can legitimately belong to a *descendant* of
    ``pid`` rather than ``pid`` itself. Every process in the subtree rooted at
    ``pid`` is part of the task and is trusted; a process outside that subtree
    (e.g. an unrelated local process racing for the port) is not.
    """
    try:
        root = psutil.Process(pid)
        processes = [root, *root.children(recursive=True)]
    except (psutil.AccessDenied, psutil.NoSuchProcess, psutil.ZombieProcess, OSError):
        return False
    for process in processes:
        try:
            connections = process.net_connections(kind="tcp")
        except (psutil.AccessDenied, psutil.NoSuchProcess, psutil.ZombieProcess, OSError):
            # A descendant may exit between enumeration and inspection — skip it
            # rather than failing verification for the whole tree.
            continue
        for connection in connections:
            if _socket_address(connection.laddr) == peer and _socket_address(connection.raddr) == local:
                return True
    return False


def _is_connection_from_process(
    conn: socket.socket,
    proc: subprocess.Popen,
    *,
    verify_timeout: float = 1.0,
    poll_interval: float = 0.05,
) -> bool:
    """
    Return whether the accepted TCP connection originates from the child process tree.

    The connection is trusted only if it belongs to ``proc.pid`` or one of its
    descendants. A freshly established connection is not always visible in
    ``/proc`` the instant it is accepted, so the lookup is retried for up to
    *verify_timeout* seconds before the connection is rejected.
    """
    peer = _socket_address(conn.getpeername())
    local = _socket_address(conn.getsockname())
    if peer is None or local is None:
        return False
    deadline = time.monotonic() + verify_timeout
    while True:
        if _connection_owned_by_process_tree(peer, local, proc.pid):
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(poll_interval)


def _is_connection_from_pid(conn: socket.socket, pid: int) -> bool:
    """
    Return whether the accepted TCP connection comes from ``pid``'s process tree, checking once.

    A connection that is not visible yet is reported as not owned, so the caller retries later
    instead of waiting here.
    """
    peer = _socket_address(conn.getpeername())
    local = _socket_address(conn.getsockname())
    return peer is not None and local is not None and _connection_owned_by_process_tree(peer, local, pid)


def _set_close_on_exec_above_stderr() -> None:
    """Mark every file descriptor above 2 close-on-exec, as ``subprocess.Popen(close_fds=True)`` does."""
    fd_dir = "/proc/self/fd" if os.path.isdir("/proc/self/fd") else "/dev/fd"
    for name in os.listdir(fd_dir):
        if (fd := int(name)) > 2:
            # The descriptor listing the directory is already closed.
            with contextlib.suppress(OSError):
                os.set_inheritable(fd, False)


def _build_runtime_env() -> dict[str, str]:
    """Return the environment for a language SDK runtime, with the Airflow config it reads resolved."""
    # A language SDK runtime cannot read Airflow's config, so the options it needs are resolved here.
    # An option without a config default gets the fallback Python uses. StartupDetails arrives too
    # late: logs may already be produced.
    return {
        **os.environ,
        "AIRFLOW__LOGGING__LOGGING_LEVEL": conf.get("logging", "logging_level", fallback="INFO"),
        "AIRFLOW__LOGGING__NAMESPACE_LEVELS": conf.get("logging", "namespace_levels", fallback=""),
        "AIRFLOW__API__BASE_URL": conf.get("api", "base_url", fallback="/"),
        "AIRFLOW__OPERATORS__DEFAULT_DEFERRABLE": str(conf.getboolean("operators", "default_deferrable")),
        "AIRFLOW__TRIGGERER__QUEUES_ENABLED": str(conf.getboolean("triggerer", "queues_enabled")),
        "AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS": conf.get("state_store", "default_retention_days"),
        "AIRFLOW__SENSORS__DEFAULT_TIMEOUT": str(conf.getfloat("sensors", "default_timeout")),
        "AIRFLOW__CORE__DEFAULT_TASK_RETRIES": str(conf.getint("core", "default_task_retries")),
        "AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY": str(conf.getint("core", "default_task_retry_delay")),
    }


def _kill_leftover_group(pid: int) -> None:
    """
    Kill what an exited runtime left in its process group, which ``getpgid`` can no longer resolve.

    A group outlives its leader, so it is reached by the leader's pid. Not when another process has
    reused that pid, since the group could then be that process's.
    """
    if psutil.pid_exists(pid):
        return
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pid, signal.SIGKILL)


def _read_available(soc: socket.socket, drain_size: int) -> bytes:
    """Return the data *soc* holds now, without waiting for more from a process that may still run."""
    soc.setblocking(False)
    chunks = []
    budget = _STARTUP_DRAIN_BUDGET
    with contextlib.suppress(BlockingIOError, OSError):
        while budget > 0 and (chunk := soc.recv(min(drain_size, budget))):
            budget -= len(chunk)
            chunks.append(chunk)
    return b"".join(chunks)


def _report_startup_output(
    target_loggers: tuple[FilteringBoundLogger, ...],
    drains: dict[str, socket.socket],
    drained: dict[socket.socket, bytes],
    drain_size: int,
) -> None:
    """
    Write what a runtime printed before it failed to connect to the task log, one event per line.

    The output goes through the forwarder a connected runtime's output goes through, rather than
    into the error message, so every line keeps its own level and timestamp. The task instance is
    not started yet when this runs. If the supervisor then finds the task was cleared while it was
    queued, it stops without reporting a state, and these lines stay in this try's local log file
    without being uploaded. They never reach another try: the log file is per try.
    """
    for key, soc in drains.items():
        output = drained[soc] + _read_available(soc, drain_size)
        level = logging.ERROR if key == "stderr" else logging.INFO
        forward = forward_to_log(target_loggers, f"task.{key}", level)
        next(forward)
        if len(output) > _STARTUP_OUTPUT_LIMIT:
            output = output[-_STARTUP_OUTPUT_LIMIT:]
            forward.send(_STARTUP_OUTPUT_TRUNCATED)
        for line in output.splitlines(keepends=True):
            forward.send(line)


@contextlib.contextmanager
def _raise_as_launch_error(prefix: str) -> Generator[None, None, None]:
    """
    Raise a failure in the block as a TaskLaunchError, so the supervisor fails the task with its reason.

    Use it only before the task instance is started: the supervisor starts the task instance itself
    when it fails one with a TaskLaunchError. A TaskLaunchError raised in the block is kept as it is.
    An OSError or ValueError, such as a missing runtime or artifact, or an artifact that cannot run,
    is retryable. Any other failure, such as a coordinator bug, is not: retrying cannot fix it.
    """
    try:
        yield
    except TaskLaunchError:
        raise
    except (OSError, ValueError) as e:
        raise TaskLaunchError(f"{prefix}: {e}") from e
    except Exception as e:
        raise TaskLaunchError(f"{prefix}: {e}", retryable=False) from e


def _accept_connections(
    servers: dict[str, socket.socket],
    drains: dict[str, socket.socket],
    proc: subprocess.Popen,
    *,
    target_loggers: tuple[FilteringBoundLogger, ...],
    max_wait: float = 10.0,
    drain_size: int = 4096,
) -> tuple[dict[socket.socket, socket.socket], dict[socket.socket, bytes]]:
    """
    Block until the subprocess connects to servers, draining stdout/stderr along the way.

    :raises TaskLaunchError: when the subprocess exits or *max_wait* elapses before it connects. What
        the subprocess wrote to the *drains* until then goes to *target_loggers* first.
    """
    accepted: dict[socket.socket, socket.socket] = {}
    drained: dict[socket.socket, bytes] = {s: b"" for s in drains.values()}

    def _fail(reason: str) -> NoReturn:
        for s in accepted.values():
            s.close()
        _report_startup_output(target_loggers, drains, drained, drain_size)
        raise TaskLaunchError(f"The runtime {reason}")

    with selectors.DefaultSelector() as sel:
        for key, soc in itertools.chain(servers.items(), drains.items()):
            sel.register(soc, selectors.EVENT_READ, data=key)
        deadline = time.monotonic() + max_wait
        while len(accepted) < len(servers):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                _fail(f"did not connect within {max_wait} seconds")
            if proc.poll() is not None:
                _fail(f"exited with {proc.returncode} before connecting")
            for event, _ in sel.select(timeout=min(remaining, 1.0)):
                soc = cast("socket.socket", event.fileobj)
                if soc in drained:
                    if incoming := soc.recv(drain_size):
                        log.debug("Draining child process stream", key=event.data)
                        drained[soc] += incoming
                    else:
                        log.warning("Child stream closed before ready!", key=event.data)
                        sel.unregister(soc)
                else:
                    log.debug("Accepting child process connection", key=event.data)
                    conn, _ = soc.accept()
                    if not _is_connection_from_process(conn, proc):
                        log.warning(
                            "Rejected connection not owned by child process",
                            key=event.data,
                            pid=proc.pid,
                            peer=conn.getpeername(),
                        )
                        conn.close()
                        continue
                    sel.unregister(soc)
                    accepted[soc] = conn
    return accepted, drained


class PopenTracker(ProcessTracker):
    """
    Process tracker backed by :class:`subprocess.Popen`.

    :meta private:
    """

    ProcessNotFound = NeverRaised
    TimeoutExpired = subprocess.TimeoutExpired

    def __init__(self, impl: subprocess.Popen) -> None:
        self._impl = impl

    @property
    def pid(self) -> int:
        return self._impl.pid

    def send_signal(self, s: signal.Signals) -> None:
        self._impl.send_signal(s)

    def wait(self, timeout: float | None) -> int:
        return self._impl.wait(timeout)


@attrs.define(kw_only=True)
class _ResourceTracker:
    """
    Context manager that auto-closes tracked sockets and terminates tracked Popen objects.

    A subprocess startup is built up incrementally: bind sockets, spawn the
    child, accept its connections. If any step fails, the half-set-up state
    must be released. Calling :meth:`track` after each successful step records
    what to release; :meth:`untrack` removes ownership once another component
    (e.g. the activity subprocess instance) has taken over.
    """

    timeout: float
    tracked: dict[int, socket.socket | subprocess.Popen] = attrs.field(init=False, factory=dict)

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        for o in self.tracked.values():
            match o:
                case socket.socket():
                    o.close()
                case subprocess.Popen():
                    signal_process_tree(o.pid, signal.SIGTERM, fallback=o.send_signal)
                    try:
                        o.wait(self.timeout)
                    except subprocess.TimeoutExpired:
                        signal_process_tree(o.pid, signal.SIGKILL, fallback=o.send_signal)
                    # A runtime that exited before connecting was already reaped, so its group
                    # is out of reach above while what it spawned is still running.
                    _kill_leftover_group(o.pid)

    def track(self, *objects: Tracked) -> tuple[Tracked, ...]:
        self.tracked.update((id(o), o) for o in objects)
        return objects

    def untrack(self, *objects: Tracked) -> tuple[Tracked, ...]:
        for o in objects:
            self.tracked.pop(id(o), None)
        return objects


@attrs.frozen(kw_only=True)
class _LaunchedRuntime:
    """A runtime that has connected to both of its servers. The tracker that launched it still owns it."""

    proc: subprocess.Popen
    comm_server: socket.socket
    logs_server: socket.socket
    stdout_r: socket.socket
    stderr_r: socket.socket
    comm: socket.socket
    logs: socket.socket
    drained: dict[socket.socket, bytes]

    def hand_over(self, tracker: _ResourceTracker) -> None:
        """Stop tracking everything, once the subprocess object of the runtime owns it."""
        tracker.untrack(
            self.stdout_r, self.stderr_r, self.comm, self.logs, self.comm_server, self.logs_server
        )
        tracker.untrack(self.proc)


def _launch_runtime(
    tracker: _ResourceTracker,
    command: Sequence[str],
    *,
    target_loggers: tuple[FilteringBoundLogger, ...],
    startup_timeout: float,
) -> _LaunchedRuntime:
    """
    Start *command* with the ``--comm`` and ``--logs`` flags appended, and block until it connects to both.

    *tracker* releases everything that was set up if this fails or the caller fails later.

    :raises TaskLaunchError: when the runtime exits or does not connect within *startup_timeout*.
    """
    comm_server, logs_server = tracker.track(_start_server(), _start_server())
    stdout_r, stdout_w = tracker.track(*socket.socketpair())
    stderr_r, stderr_w = tracker.track(*socket.socketpair())

    proc = subprocess.Popen(
        [
            *command,
            "--comm={0[0]}:{0[1]}".format(comm_server.getsockname()),
            "--logs={0[0]}:{0[1]}".format(logs_server.getsockname()),
        ],
        stdout=stdout_w.fileno(),
        stderr=stderr_w.fileno(),
        env=_build_runtime_env(),
        # Own process group, so the supervisor can signal everything the runtime
        # spawned with os.killpg, as the Python task runner has done since #65505.
        # Popen returns after exec, so the group exists before kill().
        # The supervisor object must be built with new_process_group=True to agree.
        process_group=0,
    )
    tracker.track(proc)
    for soc in tracker.untrack(stdout_w, stderr_w):
        soc.close()
    log.info("Starting subprocess", pid=proc.pid)

    socks, drained = _accept_connections(
        {"comm": comm_server, "logs": logs_server},
        {"stdout": stdout_r, "stderr": stderr_r},
        proc,
        target_loggers=target_loggers,
        max_wait=startup_timeout,
    )
    tracker.track(*socks.values())
    return _LaunchedRuntime(
        proc=proc,
        comm_server=comm_server,
        logs_server=logs_server,
        stdout_r=stdout_r,
        stderr_r=stderr_r,
        comm=socks[comm_server],
        logs=socks[logs_server],
        drained=drained,
    )


def _create_sidecar_client(proc: _PopenActivitySubprocess) -> SidecarClient:
    return SidecarClient(
        id=proc.id,
        api_client=proc.client,
        logger=proc.process_log,
        selector=proc.selector,
        app=build_task_sidecar_app(),
        target=run_task_sidecar,
    )


@attrs.define(kw_only=True)
class _PopenActivitySubprocess(ActivitySubprocess):
    """
    Activity subprocess that talks to the parent over two TCP sockets.

    The subclass-supplied *command* is launched with ``--comm=<host:port>``
    and ``--logs=<host:port>`` appended; the subprocess MUST connect back to
    both ports before *startup_timeout* elapses. Anything the subprocess
    writes to stdout/stderr before connecting is drained and forwarded to
    :meth:`_register_pipe_readers` via the ``data=`` kwarg so log lines are
    not lost.
    """

    _comm_server: socket.socket
    _logs_server: socket.socket
    _default_execution_timeout: float | None = None
    _is_dag_definition: bool = False
    """Whether the task runs from a Dag definition, whose runtime sends its Dag to have its arguments resolved."""

    @classmethod
    def start(  # type: ignore[override]
        cls,
        *,
        what: TaskInstance,
        dag_rel_path: str | os.PathLike[str],
        bundle_info,
        logger: FilteringBoundLogger | None = None,
        sentry_integration: str = "",
        command: Sequence[str],
        subprocess_schema_version: str | None = None,
        subprocess_logs_to_stdout: bool = False,
        startup_timeout: float = 10.0,
        default_execution_timeout: float | None = None,
        is_dag_definition: bool = False,
        **kwargs,
    ) -> Self:
        process_log = logger or structlog.get_logger(logger_name="task").bind()
        # 'self' only exists once the runtime has connected, so the loggers its output is forwarded
        # to are resolved here, for a launch that fails before that.
        target_loggers = cls._default_target_loggers(process_log, subprocess_logs_to_stdout)
        with _ResourceTracker(timeout=startup_timeout) as tracker:
            with _raise_as_launch_error("The runtime cannot start"):
                launched = _launch_runtime(
                    tracker, command, target_loggers=target_loggers, startup_timeout=startup_timeout
                )
                self = cls(
                    id=what.id,
                    pid=launched.proc.pid,
                    process=PopenTracker(launched.proc),
                    process_log=process_log,
                    start_time=time.monotonic(),
                    stdin=launched.comm,
                    subprocess_schema_version=subprocess_schema_version,
                    subprocess_logs_to_stdout=subprocess_logs_to_stdout,
                    default_execution_timeout=default_execution_timeout,
                    is_dag_definition=is_dag_definition,
                    # The supervisor signals the group; must agree with process_group=0 above.
                    new_process_group=True,
                    comm_server=launched.comm_server,
                    logs_server=launched.logs_server,
                    **kwargs,
                )
                self._register_pipe_readers(
                    launched.stdout_r, launched.stderr_r, launched.comm, launched.logs, data=launched.drained
                )
            self._on_child_started(
                ti=what,
                dag_rel_path=dag_rel_path,
                bundle_info=bundle_info,
                sentry_integration=sentry_integration,
            )

            # 'self' owns everything from here: it closes the pipes and the servers when the
            # subprocess exits in 'wait'. Until this point the tracker still owns them, so a
            # failure registering the pipes or starting the task instance releases them.
            launched.hand_over(tracker)

        return self

    def _on_child_started(
        self,
        *,
        ti: TaskInstance,
        dag_rel_path: str | os.PathLike[str],
        bundle_info,
        sentry_integration: str,
    ) -> None:
        self._bundle_info = bundle_info
        self._dag_rel_path = os.fspath(dag_rel_path)
        super()._on_child_started(
            ti=ti,
            dag_rel_path=dag_rel_path,
            bundle_info=bundle_info,
            sentry_integration=sentry_integration,
        )
        # A language runtime may not send SetExecutionTimeout, so the clock starts once it has the task.
        # If the runtime sends it, the clock restarts from that message.
        self._arm_execution_timeout()

    _sidecar_client: SidecarClient = attrs.field(
        default=attrs.Factory(_create_sidecar_client, takes_self=True), init=False, repr=False
    )
    _task_stopping: bool = attrs.field(default=False, init=False, repr=False)
    _needs_mapped_length: bool = attrs.field(default=False, init=False, repr=False)
    _map_length_failure: Exception | None = attrs.field(default=None, init=False, repr=False)
    _bundle_info: BundleInfo | None = attrs.field(default=None, init=False, repr=False)
    _dag_rel_path: str | None = attrs.field(default=None, init=False, repr=False)
    _stored_ti_context: TIRunContext | None = attrs.field(default=None, init=False, repr=False)
    _render_start_date: datetime | None = attrs.field(default=None, init=False, repr=False)
    _rendered_fields: dict[str, JsonValue] = attrs.field(factory=dict, init=False, repr=False)
    _retry_call: SidecarEvaluateRetryPolicy | None = attrs.field(default=None, init=False, repr=False)
    """The retry policy call that the Python sidecar has not answered yet."""
    _task_started: TaskStarted | None = attrs.field(default=None, init=False, repr=False)
    """What the runtime said its task is. Set once, by the TaskStarted of a Dag definition's runtime."""
    _hook_calls: list[SidecarHookCall] = attrs.field(factory=list, init=False, repr=False)
    """The listener hook calls that the Python sidecar has not answered yet, oldest first."""
    _succeeded: SucceedTask | None = attrs.field(default=None, init=False, repr=False)
    """The success that the runtime reported, which the success hook reads the outlet events from."""

    def _prepare_ti_context(self, ti: TaskInstance, ti_context: TIRunContext) -> TIRunContext | None:
        """
        Delete the XComs in ``ti_context.xcom_keys_to_clear`` so the launched runtime does not have to.

        Like ``XCom.delete``, this reads, deletes, then purges each XCom. A failure fails this try, as it
        does for a Python task.

        Also fills in the worker's default ``execution_timeout`` when the task sets none, and resolves
        ``ti_context.params``: the Dag run conf goes on top when ``[core] dag_run_conf_overrides_params``
        is on for this worker, then each param is validated. An invalid param fails this try before
        anything is cleared or started.

        When ``ti_context.needs_mapped_length`` is set, the supervisor measures the task's return value
        itself and clears the flag, so the runtime never sees it.

        A mapped instance of a Python Dag with a stub TaskHandler has its arguments resolved by the Python
        sidecar before the runtime starts, and the runtime gets the resolved bindings. A Dag definition's
        runtime asks for them with ``ResolveArgBindings`` instead.

        Last, it runs the Python references of the task's ``on_execute_callback``. They need the task
        instance to be started, and the runtime has not been sent the task yet.
        """
        resolved_params = None
        if ti_context.params is not None:
            try:
                resolved_params = resolve_task_params(ti_context.params, ti_context.dag_run.conf)
            except ParamValidationError as e:
                self.process_log.error("Invalid params; not running the task", error=str(e))
                self._fail_before_start(ti_context, f"Invalid params: {e}")
                return None
        # ti_context.execution_timeout is what the API server read from the serialized Dag. A task that
        # sets none gets the worker's default, as a Python task does when the worker parses its Dag.
        # A zero means no timeout, so it does not fall back.
        execution_timeout = ti_context.execution_timeout
        if execution_timeout is None:
            execution_timeout = self._default_execution_timeout
        self._execution_timeout_seconds = execution_timeout
        for key in ti_context.xcom_keys_to_clear or ():
            self.process_log.debug("Clearing XCom with key", key=key)
            try:
                _, purge = self._delete_xcom(
                    DeleteXCom(
                        key=key,
                        dag_id=ti.dag_id,
                        run_id=ti.run_id,
                        task_id=ti.task_id,
                        map_index=ti.map_index,
                    )
                )
                if purge is not None:
                    self._run_sidecar_call(purge)
            except _TaskStoppedError as e:
                if self._terminal_state == SERVER_TERMINATED:
                    # wait() reports that the server stopped this try.
                    self.process_log.warning(
                        "Stopped clearing XComs; the server stopped the task", key=key, error=e.error
                    )
                    self.kill(signal.SIGKILL)
                    return None
                self.process_log.error(
                    "Stopped clearing XComs; the task process has exited",
                    key=key,
                    exit_code=self._exit_code,
                    error=e.error,
                )
                self._fail_before_start(
                    ti_context, f"The task process exited with code {self._exit_code} before the task started"
                )
                return None
            except Exception as e:
                self.process_log.exception("Failed to clear XCom; not running the task", key=key)
                self._fail_before_start(ti_context, f"Failed to clear XCom {key!r}: {e}")
                return None
        # The supervisor has already deleted the listed XComs, so it sends the runtime an empty list.
        # If a runtime also deletes these XComs itself, the empty list keeps the runtime from deleting
        # them a second time.
        update: dict[str, Any] = {
            "xcom_keys_to_clear": [],
            "execution_timeout": execution_timeout,
            "needs_mapped_length": None,
        }
        if resolved_params is not None:
            update["params"] = resolved_params
        if not self._is_dag_definition and should_resolve_bindings(ti, ti_context.arg_bindings):
            if (resolved_bindings := self._resolve_arg_bindings(ti, ti_context)) is None:
                return None
            update["arg_bindings"] = resolved_bindings
        self._needs_mapped_length = bool(ti_context.needs_mapped_length)
        if self._needs_mapped_length:
            self._map_length_failure = XComForMappingNotPushed()
        prepared = ti_context.model_copy(update=update)
        prepared.model_fields_set.discard("needs_mapped_length")
        if self._runtime_lacks_mapped_arg_bindings(prepared):
            reason = (
                "The task's arguments need a runtime at supervisor schema version 2027-02-28 or later, "
                f"but it is at {self._subprocess_schema_version}; upgrade its SDK"
            )
            self.process_log.error(reason)
            self._fail_before_start(prepared, reason, retry=False)
            return None
        self._stored_ti_context = ti_context
        self._render_start_date = ti_context.start_date or datetime.now(tz=UTC)
        self._run_task_references(ON_EXECUTE_CALLBACK)
        if self._terminal_state == SERVER_TERMINATED:
            # The heartbeat learned that the server stopped the task and stopped the runtime. wait() reports it.
            return None
        return prepared

    def _run_task_references(
        self, callback_type: str, *, deadline: float | None = None, error: str | None = None
    ) -> None:
        """
        Run the Python references of the task's *callback_type* callbacks, each in a child.

        Nothing runs for a task that never reached its runtime. This never raises: a reference cannot fail
        the task.
        """
        if (ti_context := self._stored_ti_context) is None or self.ti is None:
            return
        if not (ti_context.callback_defs or {}).get(callback_type):
            return
        try:
            TaskReferenceRunner(
                ti=cast("TaskInstance", self.ti),
                ti_context=ti_context,
                dag_rel_path=self._dag_rel_path or "",
                client=self.client,
                logger=self.process_log,
                subprocess_logs_to_stdout=self.subprocess_logs_to_stdout,
                heartbeat=self._send_heartbeat_for_callbacks,
            ).run(callback_type, deadline=deadline, error=error)
        except Exception:
            self.process_log.exception(
                "Failed to run the Python callback references", callback_type=callback_type
            )

    def _send_heartbeat_for_callbacks(self) -> bool:
        """Heartbeat the task while a reference runs. Return False once the server has stopped it."""
        self._send_heartbeat_if_needed()
        return self._terminal_state != SERVER_TERMINATED

    def _get_ending_state(self) -> TaskInstanceState | None:
        """
        Return the state that the task ends in when it runs the callbacks and listener hooks of one, or None.

        The server's own stop runs none, and neither does a state that is not a final one for a callback, such
        as a deferral. A state that the runtime did not report has only the failure that the supervisor
        reports for it: the runtime exited without one and nothing says it should retry.
        """
        if self._terminal_state == SERVER_TERMINATED:
            return None
        state = self.final_state
        if not self._has_reported_state and state != TaskInstanceState.FAILED:
            return None
        return TaskInstanceState(state) if state in STATE_CALLBACK_TYPES else None

    def _get_state_error(self) -> str | None:
        """Return the error of a failed or retried task, masked, or None when there is none."""
        message = self._pending_terminal_state_msg
        error = getattr(message, "error", None) or getattr(message, "retry_reason", None)
        if error is None and not self._has_reported_state:
            error = f"The runtime exited with code {self._exit_code}"
        return None if error is None else str(redact(error))

    def _run_task_end(self) -> None:
        """
        Run what follows the runtime's exit, before the held state is reported.

        It is the Python references of the state, then the listener hooks of the state and the hook before
        stopping, in what is left of task_success_overtime after the state report, as a Python task's
        ``finalize()`` runs them. A failure callback therefore still sees a running task instance.
        """
        reported_at = self._task_end_time_monotonic or self._process_exit_monotonic or time.monotonic()
        window_end = reported_at + TASK_OVERTIME_THRESHOLD
        state = self._get_ending_state()
        if state is not None:
            self._run_task_references(
                STATE_CALLBACK_TYPES[state], deadline=window_end, error=self._get_state_error()
            )
        self._run_final_hooks(state, window_end)

    def _resolve_arg_bindings(
        self, ti: TaskInstance, ti_context: TIRunContext
    ) -> list[TaskArgBinding] | None:
        """
        Have the Python sidecar import the Dag file and resolve the task's arguments at this map index.

        Returns None, having stopped the task, when they cannot be resolved or a ``map()`` callable skipped
        the instance.
        """
        try:
            reply = self._run_sidecar_call(
                ResolveTaskArgs(
                    ti=ti,
                    ti_context=ti_context,
                    bundle_info=self._bundle_info,
                    dag_rel_path=self._dag_rel_path,
                )
            )
        except _TaskStoppedError as e:
            if self._terminal_state != SERVER_TERMINATED:
                self.process_log.error(
                    "Stopped resolving the task's arguments; the task process has exited",
                    exit_code=self._exit_code,
                    error=e.error,
                )
            self.kill(signal.SIGKILL)
            return None
        except Exception as e:
            self.process_log.exception("Failed to resolve the task's arguments; not running the task")
            self._fail_before_start(ti_context, f"Failed to resolve the task's arguments: {e}")
            return None
        if isinstance(reply, ArgBindingsFailed):
            self._end_before_start(ti_context, reply)
            return None
        return [
            TaskArgBinding.model_validate(binding.model_dump(mode="json", exclude_unset=True))
            for binding in reply.bindings
        ]

    def _end_before_start(self, ti_context: TIRunContext, failed: ArgBindingsFailed) -> None:
        """End a task that has not started as the sidecar says: skipped, or failed with or without retries."""
        reason = f"Failed to resolve the task's arguments: {failed.error}"
        if failed.outcome == "skip":
            self.process_log.info("A map() callable skipped the task", reason=failed.error)
            self._pending_terminal_state_msg = TaskState(
                state=TaskInstanceState.SKIPPED, end_date=datetime.now(tz=UTC)
            )
            self.kill(signal.SIGKILL)
            return
        self.process_log.error(reason)
        self._fail_before_start(ti_context, reason, retry=None if failed.outcome == "fail" else False)

    def _runtime_lacks_mapped_arg_bindings(self, ti_context: TIRunContext) -> bool:
        """Whether *ti_context* has bindings of a kind that the runtime's supervisor schema version lacks."""
        if (version := self._subprocess_schema_version) is None or not ti_context.arg_bindings:
            return False
        # Imported here, like the migrator's own cadwyn import, so a Python-only worker never pays for it.
        from airflow.sdk.execution_time.schema.versions.v2027_02_28 import (
            AddMappedStubArgBindingsToSupervisorTIRunContext,
            is_mapped_arg_binding,
        )

        if get_schema_version_migrator().has_change(
            version, AddMappedStubArgBindingsToSupervisorTIRunContext
        ):
            return False
        return any(
            is_mapped_arg_binding(binding.model_dump(mode="json")) for binding in ti_context.arg_bindings
        )

    def _fail_before_start(self, ti_context: TIRunContext, reason: str, *, retry: bool | None = None) -> None:
        """Fail a task that has not started and stop its runtime, retrying if *retry*, by default if it can."""
        end_date = datetime.now(tz=UTC)
        if retry is None:
            retry = bool(ti_context.should_retry)
        # wait() sends this outcome to the server after the runtime process exits, the same
        # way it sends an outcome that the runtime itself reported.
        self._pending_terminal_state_msg = (
            RetryTask(end_date=end_date, retry_reason=reason)
            if retry
            else TaskState(state=TaskInstanceState.FAILED, end_date=end_date, retry_reason=reason)
        )
        self.kill(signal.SIGKILL)

    def wait(self) -> int:
        code = super().wait()
        self._close_unused_sockets(self._comm_server, self._logs_server)
        return code

    def _handle_set_task_state_store(
        self, msg: SetTaskStateStore, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self._warn_if_state_oversized("Task", msg.key, msg.value)
        return super()._handle_set_task_state_store(msg, log, req_id)

    def _warn_if_state_oversized(self, kind: str, key: str, value: JsonValue) -> None:
        # A Python task warns in its own setter; a language SDK runtime cannot compute the size
        # json.dumps gives, so the supervisor warns for it in the task log.
        if (limit := conf.getint("state_store", "max_value_storage_bytes")) > 0:
            if _json_size_exceeds(value, limit):
                self.process_log.warning(
                    f"{kind} store value exceeds configured max_value_storage_bytes",
                    key=key,
                    max_value_storage_bytes=limit,
                )

    def _monitor_subprocess(self):
        try:
            super()._monitor_subprocess()
            try:
                # While the sidecar is up, and before ``wait()`` reports the held state.
                self._run_task_end()
            except Exception:
                self.process_log.exception("Failed to run the end of the task")
        finally:
            # Before ``wait()`` closes the selector that the sidecar shares.
            self._sidecar_client.close()

    def kill(
        self,
        signal_to_send: signal.Signals = signal.SIGINT,
        escalation_delay: float = 5.0,
        force: bool = False,
    ):
        self._task_stopping = True
        super().kill(signal_to_send, escalation_delay, force)

    def _service_subprocess(
        self, max_wait_time: float, raise_on_timeout: bool = False, expect_signal: None | int = None
    ):
        # The wait ends in time to cut a pending retry policy call short, even while the task is being killed.
        wait = min(max_wait_time, self._retry_cap_due_in())
        exit_code = super()._service_subprocess(wait, raise_on_timeout, expect_signal)
        if exit_code is not None:
            return exit_code
        self._cut_short_retry_call_if_needed()
        # Once the task is being stopped, a restart would run its queued calls after the task is over.
        if not self._task_stopping:
            try:
                self._sidecar_client.check_deadlines()
            except Exception:
                self.process_log.exception("Failed to check the Python sidecar's deadlines")
        return exit_code

    def _retry_cap_at(self) -> float | None:
        """
        Return the monotonic time at which a pending retry policy call is cut short, or None if nothing caps it.

        That is ``_RETRY_CAP_MARGIN`` before the next signal that ``execution_timeout`` makes the supervisor send.
        Other kills have no cap.
        """
        if self._execution_timeout_sigkill_at is not None:
            return self._execution_timeout_sigkill_at - _RETRY_CAP_MARGIN
        if self._execution_timeout_enforce_at is not None and not self._terminal_state:
            return self._execution_timeout_enforce_at - _RETRY_CAP_MARGIN
        return None

    def _retry_cap_due_in(self) -> float:
        if self._retry_call is None or (cap_at := self._retry_cap_at()) is None:
            return math.inf
        return cap_at - time.monotonic()

    def _cut_short_retry_call_if_needed(self) -> None:
        if self._retry_call is None or self._retry_cap_due_in() > 0:
            return
        call, self._retry_call = self._retry_call, None
        self.process_log.warning("The retry policy is cut short; execution_timeout is about to stop the task")
        try:
            # The call answers with its fallback, and the Python sidecar is replaced.
            self._sidecar_client.cancel(call, CUT_SHORT_ERROR)
        except Exception:
            self.process_log.exception("Failed to cut the retry policy short")

    def _call_sidecar(
        self,
        call: SidecarCall[ReplyT],
        then: Callable[[ReplyT], RequestResult],
        req_id: int,
        on_finish: Callable[[], None] | None = None,
    ) -> ResponseSent:
        """
        Answer request ``req_id`` with ``then(reply)`` once the Python sidecar has run ``call``.

        The request loop keeps servicing the task while the call runs. A call that fails fails the request.
        ``on_finish`` runs first, whichever way the call ends.
        """

        def answer(resp: BaseModel | None, error: ErrorResponse | None, **dump_opts: bool) -> None:
            if not send_unless_exited(self, resp, req_id, error, **dump_opts):
                self.process_log.warning(
                    "The runtime exited before its request was answered", request_id=req_id
                )

        def finish(outcome: ReplyT | SidecarCallFailed) -> None:
            if on_finish is not None:
                on_finish()
            try:
                if isinstance(outcome, SidecarCallFailed):
                    raise call.error_type(outcome.error)
                resp, dump_opts = then(outcome)
            except Exception as e:
                self.process_log.exception(
                    "Failed to answer a request with its Python sidecar call",
                    request_id=req_id,
                    call=type(call).__name__,
                )
                answer(None, _build_request_error(e, call.error_code))
            else:
                answer(resp, None, **dump_opts)

        self._sidecar_client.call(call, finish)
        return ResponseSent.ALREADY_SENT

    def _run_sidecar_call(self, call: SidecarCall[ReplyT]) -> ReplyT:
        """
        Run ``call`` and wait for its reply, for a caller with no request loop to return to.

        The wait ends after the call's ``timeout`` plus ``_SIDECAR_CALL_TIMEOUT``. A call with a ``timeout``
        fails sooner if it gets stuck, when the sidecar client gives up on its process, which counts from when
        the call is sent.

        :raises _TaskStoppedError: when the task is stopped before it starts, before the call returns or as it
            returns.
        :raises SidecarCallError: the call's ``error_type``, when the call fails or is not answered in time.
        """
        answer: list[ReplyT | SidecarCallFailed] = []
        self._sidecar_client.call(call, answer.append)
        deadline = time.monotonic() + (call.get_timeout() or 0.0) + _SIDECAR_CALL_TIMEOUT
        while not answer and not self._is_stopped() and (now := time.monotonic()) < deadline:
            # The task has not started, so it has no requests to read. This also checks the call's deadline.
            self._service_subprocess(max_wait_time=min(deadline - now, MIN_HEARTBEAT_INTERVAL))
            self._send_heartbeat_if_needed()
        task_stopped = self._is_stopped()
        if not answer:
            # This fails the call, or answers it with its fallback.
            reason = (
                "The task was stopped before the Python sidecar answered"
                if task_stopped
                else "The Python sidecar did not answer in time"
            )
            self._sidecar_client.cancel(call, reason)
        outcome = answer[0] if answer else SidecarCallFailed(error="The Python sidecar did not answer")
        if task_stopped:
            # The task must not start, even after a call that succeeded.
            raise _TaskStoppedError(outcome.error if isinstance(outcome, SidecarCallFailed) else None)
        if isinstance(outcome, SidecarCallFailed):
            raise call.error_type(outcome.error)
        return outcome

    def _is_stopped(self) -> bool:
        # kill() can fail to stop the process, so a server stop counts on its own.
        return self._exit_code is not None or self._terminal_state == SERVER_TERMINATED

    def _handle_set_xcom(
        self, msg: SetXCom, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        if (
            self._needs_mapped_length
            and msg.key == BaseXCom.XCOM_RETURN_KEY
            and msg.resolved_map_index == -1
            and is_own_xcom(
                cast("_OwnTaskInstance", self.ti), msg.dag_id, msg.run_id, msg.task_id, msg.resolved_map_index
            )
        ):
            # Measured on the JSON value, before the XCom backend stores it.
            measured = _measure_map_length(msg.value)
            if isinstance(measured, Exception):
                self._map_length_failure = measured
                self.send_msg(
                    None, request_id=req_id, error=_build_request_error(measured, ErrorType.GENERIC_ERROR)
                )
                return ResponseSent.ALREADY_SENT
            self._map_length_failure = None
            msg = msg.model_copy(update={"mapped_length": measured})
        xcom = _get_xcom_backend()
        if not (is_stored_through_backend(msg.key) and not _is_extra_link(msg.key) and runs_in_sidecar(xcom)):
            return handle_set_xcom(self.client, msg)
        ti = cast("_OwnTaskInstance", self.ti)
        if is_own_xcom(ti, msg.dag_id, msg.run_id, msg.task_id, msg.resolved_map_index):
            coordinate = build_own_coordinate(ti)
        else:
            coordinate = XComCoordinate(msg.dag_id, msg.run_id, msg.task_id)
        # A loop iteration has map index -1. A mapped task in a loop is not caught here, since the
        # supervisor does not parse the Dag.
        if coordinate.region_id is not None and msg.resolved_map_index == -1 and is_legacy_xcom_backend(xcom):
            error = _build_request_error(
                build_loop_error(xcom, f"Task {msg.task_id!r}"), ErrorType.XCOM_BACKEND_ERROR
            )
            self.send_msg(None, request_id=req_id, error=error)
            return ResponseSent.ALREADY_SENT
        return self._call_sidecar(
            StoreXCom.build(coordinate, msg.resolved_map_index, msg.key, msg.value),
            lambda stored: handle_set_xcom(self.client, msg.model_copy(update={"value": stored.value})),
            req_id,
        )

    def _handle_finished_task(
        self, msg: SucceedTask, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        # A consumer would otherwise end up upstream_failed with no reason.
        if self._map_length_failure is None:
            self._succeeded = msg
            return super()._handle_finished_task(msg, log, req_id)
        reason = f"Cannot map over the return value: {self._map_length_failure}"
        outcome: TaskState | RetryTask
        if self._should_retry:
            outcome = RetryTask(
                end_date=msg.end_date, rendered_map_index=msg.rendered_map_index, retry_reason=reason
            )
        else:
            outcome = TaskState(
                state=TaskInstanceState.FAILED,
                end_date=msg.end_date,
                rendered_map_index=msg.rendered_map_index,
                retry_reason=reason,
            )
        return self._handle_task_state(outcome, log, req_id)

    def _handle_resolve_arg_bindings(
        self, msg: ResolveArgBindings, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        """Have the Python sidecar resolve a Dag definition's task arguments from the Dag its runtime sent."""
        ti = cast("TaskInstance", self.ti)
        ti_context = self._stored_ti_context
        if not (
            self._is_dag_definition
            and ti_context is not None
            and should_resolve_bindings(ti, ti_context.arg_bindings)
        ):
            failed = ArgBindingsFailed(
                outcome="fail_without_retry",
                error="Only a mapped instance of a Dag definition with arguments to resolve can ask for them",
            )
            return failed, {"exclude_unset": True}
        return self._call_sidecar(
            ResolveTaskArgs(ti=ti, ti_context=ti_context, dag=msg.dag),
            lambda reply: (reply, {"exclude_unset": True}),
            req_id,
        )

    def _handle_render_template_fields(
        self, msg: RenderTemplateFields, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        """
        Have the Python sidecar render the runtime's template fields, and store them as rendered fields.

        The fields of every request are kept, since each store replaces the rows of the task instance.
        """
        ti_context = self._stored_ti_context
        start_date = self._render_start_date
        if ti_context is None or start_date is None:
            return self._answer_with_error(
                req_id, "The task has not started, so its template fields cannot render"
            )

        def store(reply: RenderedValues) -> RequestResult:
            self._rendered_fields.update(reply.rendered_fields)
            self._handle_set_rendered_fields(
                SetRenderedFields(rendered_fields=self._rendered_fields), self.process_log, req_id
            )
            return RenderedTemplateFieldsResult(values=reply.values), {}

        return self._call_sidecar(
            RenderTemplateFieldsCall(
                ti=cast("TaskInstance", self.ti),
                ti_context=ti_context,
                start_date=start_date,
                values=msg.values,
            ),
            store,
            req_id,
        )

    def _answer_with_error(self, req_id: int, message: str) -> ResponseSent:
        error = ErrorResponse(error=ErrorType.GENERIC_ERROR, detail={"status_code": None, "message": message})
        self.send_msg(None, request_id=req_id, error=error)
        return ResponseSent.ALREADY_SENT

    def _handle_evaluate_retry_policy(
        self, msg: EvaluateRetryPolicy, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        """
        Have the Python sidecar evaluate the retry policy that the runtime's Dag names, on the task's error.

        The supervisor knows every secret that the task used, so it masks the error before the sidecar sees
        it, and the reason of the decision before the runtime does. A sidecar that cannot decide fails the
        request, and the runtime treats the policy as not having decided. A call that passes its timeout
        answers ``default``, and so does one that ``execution_timeout`` is about to cut short.
        """
        ti_context = self._stored_ti_context
        start_date = self._render_start_date
        if ti_context is None or start_date is None:
            return self._answer_with_error(
                req_id, "The task has not started, so its retry policy cannot be evaluated"
            )
        try:
            call = SidecarEvaluateRetryPolicy(
                error=_mask_lang_sdk_error(msg.error),
                ref=msg.ref,
                max_tries=ti_context.max_tries,
                ti=cast("TaskInstance", self.ti),
                dag_run=ti_context.dag_run,
                start_date=start_date,
                timeout_seconds=conf.getfloat("sdk", "retry_policy_timeout"),
            )
        except Exception as e:
            self.process_log.exception("Failed to build the retry policy call", request_id=req_id)
            self.send_msg(None, request_id=req_id, error=_build_request_error(e, ErrorType.GENERIC_ERROR))
            return ResponseSent.ALREADY_SENT
        self._retry_call = call

        def forget_call() -> None:
            if self._retry_call is call:
                self._retry_call = None

        return self._call_sidecar(
            call, lambda reply: (_mask_retry_reason(reply), {}), req_id, on_finish=forget_call
        )

    def _handle_normalize_asset_uris(
        self, msg: NormalizeAssetUris, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        """
        Have the Python sidecar normalize the asset URIs that the runtime built.

        Only the sidecar runs the URI handlers of providers, so the supervisor never normalizes a URI itself.
        """
        if not msg.uris:
            return NormalizedAssetUris(uris={}), {}
        return self._call_sidecar(
            NormalizeAssetUriCall(uris=msg.uris),
            lambda reply: (NormalizedAssetUris(uris=reply.uris), {}),
            req_id,
        )

    def _handle_task_started(
        self, msg: TaskStarted, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        """
        Accept the runtime's description of its task, and start the task's listener hooks.

        The hooks run in the Python sidecar while the task goes on, and a hook cannot fail the task. The
        sidecar normalizes the declared assets as it builds the task, so the running hook always sees them
        in the form that Python stores, whether or not the runtime sends ``NormalizeAssetUris``.
        """
        self._start_listener_hooks(msg)
        return OKResponse(ok=True), {}

    def _start_listener_hooks(self, started: TaskStarted) -> None:
        """
        Fire ``on_starting`` and ``on_task_instance_running`` for a task of a Dag definition.

        A Python Dag with a stub TaskHandler fires none. The supervisor never loads the listener plugins: the
        Python sidecar does, and answers each hook at once when no listener is registered.
        """
        if not self._is_dag_definition:
            self.process_log.debug("A stub TaskHandler fires no listener hook")
            return
        if self._task_started is not None:
            self.process_log.warning("The runtime sent TaskStarted more than once; ignoring the later ones")
            return
        self._task_started = started
        self._fire_hook(OnStarting)
        self._fire_hook(OnTaskInstanceRunning)

    def _fire_hook(self, call_type: type[SidecarHookCall], **fields: Any) -> None:
        """
        Queue a listener hook for the Python sidecar, without waiting for it.

        The sidecar runs the hooks one at a time, in the order they are queued. This never raises, since no
        hook can fail the task.
        """
        call: SidecarHookCall | None = None
        try:
            if issubclass(call_type, TaskInstanceHookCall):
                fields = {
                    "ti": self.ti,
                    "ti_context": self._stored_ti_context,
                    "start_date": self._render_start_date,
                    "dag_rel_path": self._dag_rel_path or "",
                    "started": self._task_started,
                    **fields,
                }
            call = call_type(timeout_seconds=conf.getfloat("sdk", "sidecar_hook_timeout"), **fields)
            self._hook_calls.append(call)
            self._sidecar_client.call(call, lambda _: self._forget_hook(call))
        except Exception:
            self.process_log.exception("Failed to call a listener hook", hook=call_type.__name__)
            if call is not None:
                self._forget_hook(call)

    def _forget_hook(self, call: SidecarHookCall) -> None:
        with contextlib.suppress(ValueError):
            self._hook_calls.remove(call)

    def _run_final_hooks(self, state: TaskInstanceState | None, window_end: float) -> None:
        """
        Fire the hook of the final state and ``before_stopping``, then wait for every hook call to be answered.

        The calls queue behind any that the Python sidecar has not run yet, so the listeners see the hooks in
        the order that Python calls them. The wait ends at *window_end*, a monotonic time, when the server
        stops the task, or once every call has an answer.
        """
        if self._task_started is None:
            if self._is_dag_definition:
                self.process_log.debug("The runtime sent no TaskStarted, so no listener hook fires")
            return
        if self._terminal_state == SERVER_TERMINATED:
            return
        if state is not None:
            self._fire_state_hook(state)
        self._fire_hook(BeforeStopping)
        self._wait_for_hooks(window_end)

    def _fire_state_hook(self, state: TaskInstanceState) -> None:
        message = self._pending_terminal_state_msg or self._succeeded
        end_date = getattr(message, "end_date", None) or datetime.now(tz=UTC)
        match state:
            case TaskInstanceState.SUCCESS:
                outlet_events = (self._succeeded.outlet_events if self._succeeded else None) or []
                self._fire_hook(OnTaskInstanceSuccess, end_date=end_date, outlet_events=outlet_events)
            case TaskInstanceState.SKIPPED:
                self._fire_hook(OnTaskInstanceSkipped, end_date=end_date)
            case TaskInstanceState.FAILED | TaskInstanceState.UP_FOR_RETRY:
                self._fire_hook(
                    OnTaskInstanceFailed, state=state, end_date=end_date, error=self._get_state_error()
                )

    def _wait_for_hooks(self, deadline: float) -> None:
        """Service the Python sidecar until its hook calls are answered, *deadline* passes or the task is stopped."""
        while self._hook_calls and (left := deadline - time.monotonic()) > 0:
            self._service_subprocess(max_wait_time=min(left, MIN_HEARTBEAT_INTERVAL))
            self._sidecar_client.check_deadlines()
            if not self._send_heartbeat_for_callbacks():
                break
        if not self._hook_calls:
            return
        self.process_log.warning(
            "The listener hooks did not finish within the time left for the callbacks of the task; stopping them",
            unanswered=[type(call).__name__ for call in self._hook_calls],
        )
        # Newest first, so that cancelling the running call does not start the queued ones in a new process.
        for call in reversed(list(self._hook_calls)):
            self._sidecar_client.cancel(call, CUT_SHORT_ERROR)

    def _call_asset_state_api(
        self, msg: _AssetStateRequest, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        """Make the Execution API call of an asset state request, as a Python task's supervisor does."""
        match msg:
            case GetAssetStateStoreByName():
                return self._handle_get_asset_state_store_by_name(msg, log, req_id)
            case GetAssetStateStoreByUri():
                return self._handle_get_asset_state_store_by_uri(msg, log, req_id)
            case SetAssetStateStoreByName():
                return self._handle_set_asset_state_store_by_name(msg, log, req_id)
            case SetAssetStateStoreByUri():
                return self._handle_set_asset_state_store_by_uri(msg, log, req_id)
            case DeleteAssetStateStoreByName():
                return self._handle_delete_asset_state_store_by_name(msg, log, req_id)
            case DeleteAssetStateStoreByUri():
                return self._handle_delete_asset_state_store_by_uri(msg, log, req_id)
            case ClearAssetStateStoreByName():
                return self._handle_clear_asset_state_store_by_name(msg, log, req_id)
            case ClearAssetStateStoreByUri():
                return self._handle_clear_asset_state_store_by_uri(msg, log, req_id)

    def _handle_get_asset_state(
        self, msg: _GetAssetState, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        """Read an asset state value, and have the Python sidecar read it from the backend if it is a marker."""
        result, dump_opts = self._call_asset_state_api(msg, log, req_id)
        if (
            isinstance(result, AssetStateStoreResult)
            and uses_state_store_backend()
            and (ref := _unwrap_external_ref(result.value)) is not None
        ):
            return self._call_sidecar(
                UnwrapAssetState(ref=ref),
                lambda loaded: (AssetStateStoreResult(value=loaded.value), dump_opts),
                req_id,
            )
        return result, dump_opts

    def _handle_set_asset_state(
        self, msg: _SetAssetState, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        """Store an asset state value, after the Python sidecar offloads it to the backend when one is set."""
        try:
            _validate_state_store_value(msg.value)
        except ValueError as e:
            self.send_msg(None, request_id=req_id, error=_build_request_error(e, ErrorType.GENERIC_ERROR))
            return ResponseSent.ALREADY_SENT
        if not uses_state_store_backend():
            return self._store_asset_state(msg, log, req_id)
        return self._call_sidecar(
            WrapAssetState(asset=_asset_state_key(msg), key=msg.key, value=msg.value),
            lambda stored: self._store_asset_state(
                msg.model_copy(update={"value": stored.value}), log, req_id
            ),
            req_id,
        )

    def _store_asset_state(
        self, msg: _SetAssetState, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult:
        self._warn_if_state_oversized("Asset", msg.key, msg.value)
        return self._call_asset_state_api(msg, log, req_id)

    def _handle_delete_asset_state(
        self, msg: _DeleteAssetState, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        """
        Delete an asset state key, then have the Python sidecar delete it from the backend.

        The database goes first, as in ``AssetStateStoreAccessor.delete``. If the backend fails after that, the
        reference is gone, and the next write to the key overwrites the object that is left.
        """
        result = self._call_asset_state_api(msg, log, req_id)
        if not uses_state_store_backend():
            return result
        return self._call_sidecar(
            DeleteAssetBackend(asset=_asset_state_key(msg), key=msg.key), lambda _: result, req_id
        )

    def _handle_clear_asset_state(
        self, msg: _ClearAssetState, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        """Clear the asset state keys, then have the Python sidecar clear them from the backend."""
        result = self._call_asset_state_api(msg, log, req_id)
        if not uses_state_store_backend():
            return result
        return self._call_sidecar(ClearAssetBackend(asset=_asset_state_key(msg)), lambda _: result, req_id)

    def _handle_get_xcom(
        self, msg: GetXCom, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        result, dump_opts = handle_get_xcom(self.client, msg)
        # A mapped task's values are loaded one by one; the lang SDK gets either as one XCom value.
        match result:
            case XComResult(value=stored) if stored is not None:
                if not _is_loaded_through_backend():
                    return XComResult(key=msg.key, value=stored), {}
                return self._call_sidecar(
                    LoadXCom(key=msg.key, row=stored),
                    lambda loaded: (XComResult(key=msg.key, value=loaded.value), {}),
                    req_id,
                )
            case XComSequenceSliceResult(root=rows) if rows:
                if not _is_loaded_through_backend():
                    return XComResult(key=msg.key, value=rows), {}
                return self._call_sidecar(
                    LoadManyXCom(key=msg.key, rows=rows),
                    lambda loaded: (XComResult(key=msg.key, value=loaded.values), {}),
                    req_id,
                )
            case _:
                return result, dump_opts

    def _handle_get_xcom_sequence_item(
        self, msg: GetXComSequenceItem, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        result, dump_opts = handle_get_xcom_sequence_item(self.client, msg)
        if not (isinstance(result, XComSequenceIndexResult) and _is_loaded_through_backend()):
            return result, dump_opts
        return self._call_sidecar(
            LoadXCom(key=msg.key, row=result.root),
            lambda loaded: (XComSequenceIndexResult(root=loaded.value), dump_opts),
            req_id,
        )

    def _handle_get_xcom_sequence_slice(
        self, msg: GetXComSequenceSlice, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        result, dump_opts = handle_get_xcom_sequence_slice(self.client, msg)
        if not (isinstance(result, XComSequenceSliceResult) and result.root and _is_loaded_through_backend()):
            return result, dump_opts
        return self._call_sidecar(
            LoadManyXCom(key=msg.key, rows=result.root),
            lambda loaded: (XComSequenceSliceResult(root=loaded.values), dump_opts),
            req_id,
        )

    def _handle_delete_xcom(
        self, msg: DeleteXCom, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        result, purge = self._delete_xcom(msg)
        if purge is None:
            return result
        # A failed purge fails the request, as XCom.delete does.
        return self._call_sidecar(purge, lambda _: result, req_id)

    def _delete_xcom(self, msg: DeleteXCom) -> tuple[RequestResult, PurgeXCom | None]:
        """
        Delete an XCom, and return the call that purges it from the XCom backend as ``XCom.delete`` does.

        The read is not guarded, as in ``XCom.delete``, since skipping the purge would silently leave the
        stored data behind.
        """
        if not runs_in_sidecar(_get_xcom_backend()):
            return handle_delete_xcom(self.client, msg), None
        row, _ = handle_get_xcom(
            self.client,
            GetXCom(
                key=msg.key,
                dag_id=msg.dag_id,
                run_id=msg.run_id,
                task_id=msg.task_id,
                map_index=msg.map_index,
            ),
        )
        result = handle_delete_xcom(self.client, msg)
        if isinstance(row, XComResult) and row.value is not None:
            return result, PurgeXCom(key=msg.key, row=row.value)
        return result, None

    _request_handlers: ClassVar[dict[type[BaseModel], RequestHandler[Any]]] = {
        **ActivitySubprocess._request_handlers,
        **dict(
            [
                register_request_method(ClearAssetStateStoreByName, _handle_clear_asset_state),
                register_request_method(ClearAssetStateStoreByUri, _handle_clear_asset_state),
                register_request_method(DeleteAssetStateStoreByName, _handle_delete_asset_state),
                register_request_method(DeleteAssetStateStoreByUri, _handle_delete_asset_state),
                register_request_method(DeleteXCom, _handle_delete_xcom),
                register_request_method(EvaluateRetryPolicy, _handle_evaluate_retry_policy),
                register_request_method(GetAssetStateStoreByName, _handle_get_asset_state),
                register_request_method(GetAssetStateStoreByUri, _handle_get_asset_state),
                register_request_method(GetXCom, _handle_get_xcom),
                register_request_method(ResolveArgBindings, _handle_resolve_arg_bindings),
                register_request_method(GetXComSequenceItem, _handle_get_xcom_sequence_item),
                register_request_method(GetXComSequenceSlice, _handle_get_xcom_sequence_slice),
                register_request_method(NormalizeAssetUris, _handle_normalize_asset_uris),
                register_request_method(RenderTemplateFields, _handle_render_template_fields),
                register_request_method(SetAssetStateStoreByName, _handle_set_asset_state),
                register_request_method(SetAssetStateStoreByUri, _handle_set_asset_state),
                register_request_method(SetXCom, _handle_set_xcom),
                register_request_method(SucceedTask, _handle_finished_task),
                register_request_method(TaskStarted, _handle_task_started),
            ]
        ),
    }


def _measure_map_length(value: JsonValue) -> int | Exception:
    """Return the length a mapped task expands over, or why it cannot, as a Python task reports it."""
    if value is None:
        return XComForMappingNotPushed()
    if not is_mappable_value(value):
        return UnmappableXComTypePushed(value)
    return len(value)


def _asset_state_key(msg: _AssetStateRequest) -> AssetStateKey:
    """Return the asset that ``msg`` addresses, by name or by URI as the runtime did."""
    if isinstance(
        msg,
        (
            GetAssetStateStoreByName,
            SetAssetStateStoreByName,
            DeleteAssetStateStoreByName,
            ClearAssetStateStoreByName,
        ),
    ):
        return AssetStateKey(name=msg.name)
    return AssetStateKey(uri=msg.uri)


def _mask_lang_sdk_error(error: LangSdkError) -> LangSdkError:
    """Mask the secrets that the supervisor knows in the message and stack of ``error``."""
    return error.model_copy(
        update={
            "message": str(redact(error.message)),
            "stack": None if error.stack is None else str(redact(error.stack)),
        }
    )


def _mask_retry_reason(decision: RetryDecisionResult) -> RetryDecisionResult:
    if decision.reason is None:
        return decision
    return decision.model_copy(update={"reason": str(redact(decision.reason))})


def _build_request_error(exc: Exception, error_code: ErrorType) -> ErrorResponse:
    """Report ``exc`` to the runtime as ``error_code``, unless the API server rejected the request."""
    if isinstance(exc, ServerResponseError):
        return ErrorResponse.from_server_error(exc)
    return ErrorResponse(
        error=error_code,
        detail={"status_code": None, "message": str(exc), "exception_type": type(exc).__name__},
    )


def _get_xcom_backend() -> type[BaseXCom]:
    from airflow.sdk.execution_time import xcom

    return xcom.XCom


def _is_loaded_through_backend() -> bool:
    return runs_in_sidecar(_get_xcom_backend())


def _is_extra_link(key: str) -> bool:
    """
    Whether ``key`` holds an operator extra link, which the UI reads from the XCom row as it is.

    A runtime does not say that a key holds a link, so this goes by the default
    ``BaseOperatorLink.xcom_key``, which is the only key a runtime writes a link under today.
    """
    return key.startswith(_EXTRA_LINK_XCOM_KEY_PREFIX)


def _resolve_bundle(bundle_info: BundleInfo, logger: FilteringBoundLogger) -> BaseDagBundle:
    """
    Materialize the Dag bundle of *bundle_info*, pinned to a concrete version.

    *logger* is the task logger, so materialization failures surface in the task log.

    :raises TaskLaunchError: when the bundle cannot be read.
    """
    cannot_read = f"Dag bundle {bundle_info.name!r} cannot be read"
    try:
        bundle = initialize_pinned_bundle(bundle_info, logger)
    except Exception as e:
        raise TaskLaunchError(f"{cannot_read}: {e}") from e
    try:
        bundle.path.stat()
    except (FileNotFoundError, NotADirectoryError):
        raise TaskLaunchError(f"{cannot_read}: it resolved to {bundle.path}, which does not exist.") from None
    except OSError as e:
        raise TaskLaunchError(f"{cannot_read}: {e}") from e
    return bundle


def _is_file_in_bundle(bundle: BaseDagBundle, rel_path: str) -> bool:
    """
    Return whether *rel_path* names a file inside *bundle*.

    *rel_path* must be a relative path inside the bundle, with no ``..`` part. A symlink in the
    bundle is followed, as the Dag processor follows it when it lists the bundle's files.
    """
    path = PurePosixPath(rel_path)
    if path.is_absolute() or ".." in path.parts:
        return False
    try:
        return stat.S_ISREG((bundle.path / path).stat().st_mode)
    except (FileNotFoundError, NotADirectoryError):
        return False


def _get_default_execution_timeout() -> float | None:
    """
    Return the worker's ``[core] default_task_execution_timeout`` in seconds, or None when it is unset.

    Read before the task instance is started, so a value that is not a number fails the task with
    the reason in its task log.

    :raises TaskLaunchError: when the value is not a number. Retrying on the same worker reads the
        same value, so this does not retry.
    """
    try:
        default = conf.gettimedelta("core", "default_task_execution_timeout")
    except AirflowConfigException as e:
        raise TaskLaunchError(str(e), retryable=False) from e
    return None if default is None else default.total_seconds()


def _require_supported_schema_version(version: str) -> None:
    """
    Check that the supervisor of this worker's Task SDK knows *version*.

    :raises TaskLaunchError: when it does not. Retrying cannot fix it, so this does not retry.
    """
    try:
        get_schema_version_migrator().resolve_version(version)
    except ValueError as e:
        raise TaskLaunchError(
            f"The runtime uses supervisor schema version {version!r}, which this worker's Task SDK "
            "does not support. Upgrade the worker's Airflow, or rebuild the artifact against it.",
            retryable=False,
        ) from e


def _require_callback_schema_version(version: str) -> None:
    """
    Check that a runtime at supervisor schema *version* knows the messages that start a callback.

    :raises TaskLaunchError: when it does not. Retrying cannot fix it, so this does not retry.
    """
    if version < _CALLBACK_SCHEMA_VERSION:
        raise TaskLaunchError(
            f"The runtime uses supervisor schema version {version!r}, which cannot run callbacks. "
            f"It needs version {_CALLBACK_SCHEMA_VERSION} or later; upgrade its SDK",
            retryable=False,
        )


@attrs.define(kw_only=True)
class SubprocessCoordinator(BaseCoordinator):
    """
    Abstract base for coordinators that launch a subprocess and IPC over TCP sockets.

    Subclasses provide the per-task subprocess command and the supervisor
    wire-schema version via :meth:`_build_execute_task_command`. The rest of
    the socket lifecycle — listening, spawning the child, accepting
    connections, draining startup output, and tearing everything down on
    failure — is handled here.

    :param task_startup_timeout: Maximum time the coordinator waits for the
        subprocess to connect to both servers, in seconds. The default is 10
        seconds.
    :param task_handler_bundle_name: Name of the Dag bundle that holds the compiled
        task handlers. It must be registered in ``[dag_processor] dag_bundle_config_list``.
        If unset, the task's own Dag bundle is used. A named bundle resolves to the
        version current when the task starts; the task's own bundle uses the run's
        version. Either way the resolved version is pinned for the whole task.
        A task of a native Dag does not read this bundle: it runs its own Dag file.
    """

    task_startup_timeout: float = 10.0
    task_handler_bundle_name: str | None = None

    _active_scan_roots: tuple[pathlib.Path, ...] | None = attrs.field(init=False, default=None)

    def _resolve_artifact_bundle(
        self, bundle_info: BundleInfo, logger: FilteringBoundLogger
    ) -> BaseDagBundle:
        """
        Materialize the Dag bundle holding the artifacts for a task of *bundle_info*.

        That is the bundle named by ``task_handler_bundle_name``, or the task's own
        bundle when it is unset. *logger* is the task logger, so materialization
        failures surface in the task log.

        :raises TaskLaunchError: when the bundle cannot be read.
        """
        if self.task_handler_bundle_name is None:
            target = bundle_info
        else:
            target = BundleInfo(name=self.task_handler_bundle_name)
        return _resolve_bundle(target, logger)

    def _get_scan_roots(self) -> tuple[pathlib.Path, ...]:
        """Return the artifact roots resolved for the active task or Dag parse."""
        if self._active_scan_roots is None:
            raise RuntimeError(
                "_get_scan_roots requires an active task or Dag parse; call it during execute_task or parse_dag."
            )
        return self._active_scan_roots

    def _build_execute_task_command(self, *, what: TaskInstance) -> tuple[list[str], str | None]:
        """
        Build the subprocess command and resolve its supervisor wire-schema version for *what*.

        Subclasses can retrieve the directories to scan for artifacts with
        :meth:`_get_scan_roots`.
        Returns a ``(command, subprocess_schema_version)`` pair. *command* MUST
        NOT include the ``--comm`` / ``--logs`` flags — those are appended by
        :class:`_PopenActivitySubprocess` once the listening sockets have been
        bound. A ``None`` schema version disables schema migration; messages are
        then exchanged at the runtime's native wire format.

        Raise ``TaskLaunchError(..., retryable=...)`` when the implementation knows whether
        retrying can help. Any other exception is reported as a launch failure with a
        retryability guessed from its type.
        """
        raise NotImplementedError

    def _build_dag_file_command(
        self, *, what: TaskInstance, path: pathlib.Path
    ) -> tuple[list[str], str | None]:
        """
        Build the command that runs *what* from the native Dag file at *path*.

        Subclasses can retrieve the root of the Dag bundle holding *path* with
        :meth:`_get_scan_roots`. The contract is that of :meth:`_build_execute_task_command`,
        including how to report whether a failure is worth retrying. Raise an exception when the
        file cannot run *what*.
        """
        raise NotImplementedError(f"{type(self).__name__} cannot run the tasks of a native Dag")

    def _build_parse_dag_command(self, *, path: pathlib.Path) -> tuple[list[str], str | None]:
        """
        Build the command that parses the Dag file at *path* and resolve its wire-schema version.

        Subclasses can retrieve the directories to scan for artifacts with
        :meth:`_get_scan_roots`; for a parse they are the Dag bundle's root. The contract is
        that of :meth:`_build_execute_task_command`: *command* MUST NOT include the
        ``--comm`` / ``--logs`` flags.
        """
        raise NotImplementedError

    def _build_callback_command(self, *, path: pathlib.Path) -> tuple[list[str], str | None]:
        """
        Build the command that runs the callbacks of the native Dag file at *path*.

        The contract is that of :meth:`_build_execute_task_command`. By default it is the command that
        parses the file, because one runtime serves both. Subclasses can retrieve the root of the Dag
        bundle holding *path* with :meth:`_get_scan_roots`.
        """
        return self._build_parse_dag_command(path=path)

    def parse_dag(
        self,
        *,
        path: pathlib.Path,
        bundle_path: pathlib.Path,
        comm_address: tuple[str, int],
        logs_address: tuple[str, int],
        report_schema_version: Callable[[str | None], None],
    ) -> NoReturn:
        """
        Replace the current process with the runtime that parses the Dag file at *path*.

        Call this in a child process whose standard streams are already set up; the runtime
        inherits them and no other file descriptor. The command and its supervisor wire-schema
        version are resolved against *bundle_path*, and the version is passed to
        *report_schema_version* just before the exec. The runtime connects back to
        *comm_address* and *logs_address*.

        :raises Exception: when the command cannot be resolved or started; the process is then
            unchanged.
        """
        with self._set_scan_roots([bundle_path]):
            command, schema_version = self._build_parse_dag_command(path=path)
        if schema_version is not None:
            get_schema_version_migrator().resolve_version(schema_version)
        argv = [
            *command,
            f"--comm={comm_address[0]}:{comm_address[1]}",
            f"--logs={logs_address[0]}:{logs_address[1]}",
        ]
        report_schema_version(schema_version)
        # Python ignores these at startup and exec keeps ignored signals; subprocess.Popen resets
        # them the same way for the task runtime.
        for name in ("SIGPIPE", "SIGXFSZ"):
            if (sig := getattr(signal, name, None)) is not None:
                signal.signal(sig, signal.SIG_DFL)
        _set_close_on_exec_above_stderr()
        os.execvpe(argv[0], argv, _build_runtime_env())

    @contextlib.contextmanager
    def _set_scan_roots(self, roots: Sequence[pathlib.Path]):
        """Expose *roots* to the command builder for the duration of the task or Dag parse."""
        if self._active_scan_roots is not None:
            raise RuntimeError("SubprocessCoordinator.execute_task and parse_dag are not re-entrant.")
        self._active_scan_roots = tuple(roots)
        try:
            yield
        finally:
            self._active_scan_roots = None

    def _is_native_dag_file(self, rel_path: str, bundle_name: str) -> bool:
        """
        Return whether *rel_path* is a native Dag file, which this coordinator must run.

        :raises TaskLaunchError: when the bundle's Dag importers cannot be built, the coordinator class
            of the file's importer cannot be loaded, or the file is a native Dag file of a runtime that
            this coordinator does not run. None of these retries.
        """
        try:
            importer = find_claiming_importer(rel_path, bundle_name)
        except Exception as e:
            raise TaskLaunchError(
                f"Cannot tell whether {rel_path!r} is a native Dag file, because the Dag importers of "
                f"Dag bundle {bundle_name!r} cannot be built: {e.__cause__ or e}",
                retryable=False,
            ) from e
        if importer is None:
            return False
        try:
            runtime = import_string(importer.coordinator_classpath)
            is_runtime = isinstance(self, runtime)
        except Exception as e:
            raise TaskLaunchError(
                f"{rel_path!r} is a native Dag file, but its coordinator class "
                f"{importer.coordinator_classpath!r} cannot be loaded: {e}",
                retryable=False,
            ) from e
        if not is_runtime:
            raise TaskLaunchError(
                f"{rel_path!r} is a native Dag file that a {runtime.__name__} runs, but the task's queue "
                f"routes it to a {type(self).__name__}. Route the queue to a {runtime.__name__} in "
                "[sdk] queue_to_coordinator.",
                retryable=False,
            )
        return True

    def _build_native_task_command(
        self, *, what: TaskInstance, bundle: BaseDagBundle, rel_path: str
    ) -> tuple[list[str], str | None]:
        """
        Check that *rel_path* is a file of *bundle* that this coordinator can run, and return its command.

        :raises TaskLaunchError: when the file is missing or cannot be read, or cannot run *what*.
        """
        return self._build_native_command(
            bundle=bundle,
            rel_path=rel_path,
            build=lambda path: self._build_dag_file_command(what=what, path=path),
        )

    def _build_native_command(
        self,
        *,
        bundle: BaseDagBundle,
        rel_path: str,
        build: Callable[[pathlib.Path], tuple[list[str], str | None]],
    ) -> tuple[list[str], str | None]:
        """
        Check that *rel_path* is a file of *bundle*, and return the command that *build* makes for it.

        :raises TaskLaunchError: when the file is missing or cannot be read, or *build* fails.
        """
        version = f" at version {bundle.version!r}" if bundle.version is not None else ""
        try:
            is_file = _is_file_in_bundle(bundle, rel_path)
        except OSError as e:
            raise TaskLaunchError(
                f"Dag file {rel_path!r} in Dag bundle {bundle.name!r}{version} cannot be read: {e}"
            ) from e
        if not is_file:
            raise TaskLaunchError(
                f"Dag file {rel_path!r} is not a file in Dag bundle {bundle.name!r}{version}"
            )
        with _raise_as_launch_error(
            f"Dag file {rel_path!r} in Dag bundle {bundle.name!r}{version} cannot run"
        ):
            command, schema_version = build(bundle.path / rel_path)
        return command, schema_version

    def execute_task(
        self,
        *,
        what: TaskInstance,
        dag_rel_path: str | os.PathLike[str],
        bundle_info: BundleInfo,
        client: Client,
        logger: FilteringBoundLogger | None = None,
        sentry_integration: str = "",
        subprocess_logs_to_stdout: bool,
        **kwargs,
    ) -> BaseCoordinator.ExecutionResult:
        """
        Run *what*.

        A task of a native Dag runs its own Dag file, *dag_rel_path* in the Dag bundle of
        *bundle_info* at the version of the run, and never another Dag file. Its runtime may still
        read other files of the bundle, such as the JARs on a Java classpath. Any other task runs the
        artifact found by scanning the bundle that holds the artifacts.

        :raises TaskLaunchError: when the runtime cannot start: a native Dag file cannot run, the
            artifact of any other task cannot be found or run, the artifact needs a supervisor schema
            version that this worker's Task SDK does not support, or the runtime exits or times out
            before it connects.
        """
        task_logger = logger or log
        rel_path = os.fspath(dag_rel_path)
        with contextlib.ExitStack() as stack:
            with _raise_as_launch_error(
                f"Cannot prepare the runtime of task {what.task_id!r} in Dag {what.dag_id!r}"
            ):
                default_execution_timeout = _get_default_execution_timeout()
                is_native = self._is_native_dag_file(rel_path, bundle_info.name)
                if is_native:
                    bundle = _resolve_bundle(bundle_info, task_logger)
                else:
                    bundle = self._resolve_artifact_bundle(bundle_info, task_logger)
                # Hold the version lock across start()/wait() so bundle cleanup cannot
                # rmtree a version this task is still reading from, mirroring
                # task_runner.main() for the Python task path.
                stack.enter_context(BundleVersionLock(bundle_name=bundle.name, bundle_version=bundle.version))
                stack.enter_context(self._set_scan_roots([bundle.path]))
                if is_native:
                    command, subprocess_schema_version = self._build_native_task_command(
                        what=what, bundle=bundle, rel_path=rel_path
                    )
                else:
                    command, subprocess_schema_version = self._build_execute_task_command(what=what)
                if subprocess_schema_version is not None:
                    _require_supported_schema_version(subprocess_schema_version)
            process = _PopenActivitySubprocess.start(
                what=what,
                dag_rel_path=dag_rel_path,
                bundle_info=bundle_info,
                client=client,
                logger=logger,
                subprocess_logs_to_stdout=subprocess_logs_to_stdout,
                sentry_integration=sentry_integration,
                command=command,
                subprocess_schema_version=subprocess_schema_version,
                startup_timeout=self.task_startup_timeout,
                default_execution_timeout=default_execution_timeout,
                is_dag_definition=is_native,
            )
            exit_code = process.wait()
            return self.ExecutionResult(exit_code, process.final_state)

    def execute_callback(
        self,
        *,
        request: CallbackRequestLike,
        client: Client,
        logger: FilteringBoundLogger | None = None,
        subprocess_logs_to_stdout: bool,
        **kwargs,
    ) -> BaseCoordinator.CallbackResult:
        """
        Run *request* in the runtime of its native Dag file.

        The runtime runs the Dag file *request* names, at the version of the run in its Dag bundle, as
        :meth:`execute_task` does for a task of a native Dag. It gets *request* as its first message.

        :raises CallbackLaunchError: when the file is not a native Dag file that this coordinator runs,
            cannot be read or run, the runtime needs a supervisor schema version that this worker's Task
            SDK does not support or is too old to run callbacks, or the runtime exits or times out before
            it connects.
        """
        # circular: the host builds on the launch helpers of this module
        from airflow.sdk.coordinators._callback_host import _PopenCallbackSubprocess

        task_logger = logger or log
        rel_path = request.dag_rel_path
        bundle_info = request.bundle_info
        with contextlib.ExitStack() as stack:
            try:
                with _raise_as_launch_error(
                    f"Cannot prepare the runtime of the callbacks of Dag {request.dag_id!r}"
                ):
                    if not self._is_native_dag_file(rel_path, bundle_info.name):
                        raise TaskLaunchError(
                            f"{rel_path!r} is not a native Dag file, so no runtime runs its callbacks",
                            retryable=False,
                        )
                    bundle = _resolve_bundle(bundle_info, task_logger)
                    stack.enter_context(
                        BundleVersionLock(bundle_name=bundle.name, bundle_version=bundle.version)
                    )
                    stack.enter_context(self._set_scan_roots([bundle.path]))
                    command, subprocess_schema_version = self._build_native_command(
                        bundle=bundle,
                        rel_path=rel_path,
                        build=lambda path: self._build_callback_command(path=path),
                    )
                    if subprocess_schema_version is not None:
                        _require_supported_schema_version(subprocess_schema_version)
                        _require_callback_schema_version(subprocess_schema_version)
                process = _PopenCallbackSubprocess.start(
                    request=request,
                    client=client,
                    logger=logger,
                    subprocess_logs_to_stdout=subprocess_logs_to_stdout,
                    command=command,
                    subprocess_schema_version=subprocess_schema_version,
                    startup_timeout=self.task_startup_timeout,
                )
            except TaskLaunchError as e:
                raise CallbackLaunchError(str(e)) from e
            exit_code = process.wait()
        if exit_code == 0:
            return self.CallbackResult(exit_code, "success")
        return self.CallbackResult(exit_code, "failed", f"The runtime exited with code {exit_code}")
