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
Host of a language SDK runtime that runs callbacks outside a task's own run.

``SubprocessCoordinator.execute_callback`` starts the runtime the way it starts a task's, sends it the
callback request as its first message, and serves the read-only calls it makes until it exits.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, ClassVar
from uuid import uuid4

import attrs
import structlog
from pydantic import TypeAdapter

from airflow.sdk.coordinators._subprocess import (
    PopenTracker,
    _launch_runtime,
    _raise_as_launch_error,
    _ResourceTracker,
)
from airflow.sdk.execution_time.callback_supervisor import CallbackSubprocess
from airflow.sdk.execution_time.comms import ToSupervisor

if TYPE_CHECKING:
    import socket
    from collections.abc import Sequence
    from typing import Self

    from structlog.typing import FilteringBoundLogger

    from airflow.sdk.api.client import Client
    from airflow.sdk.execution_time.coordinator import CallbackRequestLike

log: FilteringBoundLogger = structlog.get_logger(logger_name="coordinators.callback_host")


@attrs.define(kw_only=True)
class _PopenCallbackSubprocess(CallbackSubprocess):
    """
    Callback subprocess that talks to the parent over two TCP sockets, as a task's runtime does.

    It serves what :class:`~airflow.sdk.execution_time.callback_supervisor.CallbackSubprocess` serves.
    Any other request, such as an XCom write, is answered with an error. A callback has no task instance
    to heartbeat and no row to report to, so the exit code is the outcome.
    """

    _comm_server: socket.socket
    _logs_server: socket.socket

    # Decodes every message a task's runtime can send, so one that is not served is refused as
    # unhandled rather than as a message that cannot be decoded.
    decoder: ClassVar[TypeAdapter[ToSupervisor]] = TypeAdapter(ToSupervisor)  # type: ignore[assignment]

    @classmethod
    def start(  # type: ignore[override]
        cls,
        *,
        request: CallbackRequestLike,
        client: Client,
        command: Sequence[str],
        subprocess_schema_version: str | None = None,
        logger: FilteringBoundLogger | None = None,
        subprocess_logs_to_stdout: bool = False,
        startup_timeout: float = 10.0,
    ) -> Self:
        """
        Launch the runtime with *command*, and send it *request*.

        :raises TaskLaunchError: when the runtime cannot start, or does not connect within
            *startup_timeout*.
        """
        process_log = logger or structlog.get_logger(logger_name="callback").bind()
        target_loggers = cls._default_target_loggers(process_log, subprocess_logs_to_stdout)
        with _ResourceTracker(timeout=startup_timeout) as tracker:
            with _raise_as_launch_error("The runtime cannot start"):
                launched = _launch_runtime(
                    tracker, command, target_loggers=target_loggers, startup_timeout=startup_timeout
                )
                self = cls(
                    id=uuid4(),
                    pid=launched.proc.pid,
                    process=PopenTracker(launched.proc),
                    process_log=process_log,
                    start_time=time.monotonic(),
                    stdin=launched.comm,
                    subprocess_schema_version=subprocess_schema_version,
                    subprocess_logs_to_stdout=subprocess_logs_to_stdout,
                    # The supervisor signals the group; must agree with process_group=0 of the launch.
                    new_process_group=True,
                    client=client,
                    comm_server=launched.comm_server,
                    logs_server=launched.logs_server,
                )
                self._register_pipe_readers(
                    launched.stdout_r, launched.stderr_r, launched.comm, launched.logs, data=launched.drained
                )
            self._send_startup_details(request)
            launched.hand_over(tracker)
        return self

    def _send_startup_details(self, request: CallbackRequestLike) -> None:
        try:
            self.send_msg(request, request_id=0)
        except (BrokenPipeError, ConnectionResetError):
            log.debug("Couldn't send the callback to the runtime; it died very early", pid=self.pid)

    def wait(self) -> int:
        code = super().wait()
        self._close_unused_sockets(self._comm_server, self._logs_server)
        return code
