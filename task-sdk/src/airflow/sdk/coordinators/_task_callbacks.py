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
Python references in the callbacks of a Lang SDK task.

The runtime runs the SDK functions of a task's callbacks. The Python references that the Execution API
returns in the run context as ``callback_defs`` run here instead, each in a
:class:`~airflow.sdk.execution_time.callback_supervisor.CallbackSubprocess`, so no user code runs in the
supervisor. A child logs into the task's log for the try and keeps the task instance heartbeating while it
runs. A reference that raises is logged and does not change the state of the task.
"""

from __future__ import annotations

import signal
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, cast

import attrs

from airflow.sdk.api.datamodels._generated import TaskInstanceState
from airflow.sdk.definitions.context import CallbackMeta, CallbackSource
from airflow.sdk.execution_time.callback_supervisor import SERDE_KWARGS_ENCODING, CallbackSubprocess
from airflow.sdk.execution_time.context import build_dag_run_context
from airflow.sdk.serde import DATA

if TYPE_CHECKING:
    from collections.abc import Callable

    from structlog.typing import FilteringBoundLogger

    from airflow.sdk.api.client import Client
    from airflow.sdk.api.datamodels._generated import TaskInstance, TIRunContext
    from airflow.sdk.definitions.context import Context

ON_EXECUTE_CALLBACK: Final = "on_execute_callback"
STATE_CALLBACK_TYPES: Final[dict[str, str]] = {
    TaskInstanceState.SUCCESS: "on_success_callback",
    TaskInstanceState.FAILED: "on_failure_callback",
    TaskInstanceState.UP_FOR_RETRY: "on_retry_callback",
    TaskInstanceState.SKIPPED: "on_skipped_callback",
}
"""The callback type that runs for each final state of a task. Any other state runs none."""

_ERROR_CALLBACK_TYPES: Final = frozenset({"on_failure_callback", "on_retry_callback"})
_STOP_ESCALATION_DELAY: Final = 5.0


@attrs.define(kw_only=True)
class _ReferenceSubprocess(CallbackSubprocess):
    """
    The child that runs one reference.

    It sends the task's heartbeat while it runs, and is stopped when the server stops the task or at
    *deadline*, a monotonic time. Its log is the task's own, which the task uploads when it ends.
    """

    _heartbeat: Callable[[], bool]
    _deadline: float | None = None
    _stopped: bool = attrs.field(default=False, init=False)

    def _service_subprocess(
        self, max_wait_time: float, raise_on_timeout: bool = False, expect_signal: None | int = None
    ):
        if self._deadline is not None and not self._stopped:
            max_wait_time = min(max_wait_time, self._deadline - time.monotonic())
        exit_code = super()._service_subprocess(max_wait_time, raise_on_timeout, expect_signal)
        if exit_code is None and not self._stopped:
            if not self._heartbeat():
                self._stop("The server stopped the task")
            elif self._deadline is not None and time.monotonic() >= self._deadline:
                self._stop("The time left for the callbacks of the task is over")
        return exit_code

    def _stop(self, reason: str) -> None:
        self._stopped = True
        self.process_log.warning("Stopping a Python callback reference", reason=reason, pid=self.pid)
        self.kill(signal.SIGTERM, escalation_delay=_STOP_ESCALATION_DELAY, force=True)

    def _upload_logs(self):
        """Do nothing: the task uploads its log once, when it ends."""


@attrs.define(kw_only=True)
class TaskReferenceRunner:
    """
    Runs the Python references of the callbacks of one task instance.

    *heartbeat* sends the heartbeat of the task instance. It returns False once the server has stopped
    the task, and the runner then starts no more references.
    """

    ti: TaskInstance
    ti_context: TIRunContext
    dag_rel_path: str
    client: Client
    logger: FilteringBoundLogger
    subprocess_logs_to_stdout: bool
    heartbeat: Callable[[], bool]
    _task_stopped: bool = attrs.field(default=False, init=False)

    def run(self, callback_type: str, *, deadline: float | None = None, error: str | None = None) -> None:
        """
        Run the references of *callback_type* in order, each to its end.

        A reference gets what is left of the time up to *deadline*, a monotonic time, and the references
        that start after it are skipped. *error* is the error of a failure or retry callback.
        """
        references = (self.ti_context.callback_defs or {}).get(callback_type) or []
        if not references:
            return
        self.logger.info(
            "Running Python callback references", callback_type=callback_type, count=len(references)
        )
        for position, entry in enumerate(references):
            if self._task_stopped:
                return
            if deadline is not None and time.monotonic() >= deadline:
                self.logger.warning(
                    "The time left for the callbacks of the task is over; skipping the Python references",
                    callback_type=callback_type,
                    skipped=len(references) - position,
                )
                return
            self._run_reference(callback_type, entry, deadline, error)

    def _run_reference(
        self, callback_type: str, entry: dict[str, Any], deadline: float | None, error: str | None
    ) -> None:
        try:
            data = entry[DATA]
            path = data["path"]
            kwargs = data.get("kwargs") or {}
        except (KeyError, TypeError):
            self.logger.exception("A callback reference of the task has no path", callback_type=callback_type)
            return
        try:
            process = _ReferenceSubprocess.start(
                id=str(self.ti.id),
                callback_path=path,
                callback_kwargs=kwargs,
                callback_kwargs_encoding=SERDE_KWARGS_ENCODING,
                dag_rel_path=Path(self.dag_rel_path),
                client=self.client,
                logger=self.logger,
                context_builder=lambda: self._build_context(callback_type, error),
                subprocess_logs_to_stdout=self.subprocess_logs_to_stdout,
                heartbeat=self._send_heartbeat,
                deadline=deadline,
            )
            exit_code = process.wait()
        except Exception:
            self.logger.exception("Failed to run a Python callback reference", path=path)
            return
        if exit_code != 0:
            self.logger.error(
                "A Python callback reference failed",
                callback_type=callback_type,
                path=path,
                exit_code=exit_code,
            )

    def _send_heartbeat(self) -> bool:
        if not self.heartbeat():
            self._task_stopped = True
        return not self._task_stopped

    def _build_context(self, callback_type: str, error: str | None) -> Context:
        """Build the context in the child from the task instance and Dag run. It has no task, Dag or params."""
        context: dict[str, Any] = dict(
            build_dag_run_context(self.ti_context.dag_run, multi_team=bool(self.ti_context.multi_team))
        )
        context["ti"] = context["task_instance"] = self.ti
        context["callback"] = CallbackMeta(source=CallbackSource.TASK)
        if callback_type in _ERROR_CALLBACK_TYPES:
            context["exception"] = Exception(error) if error else None
        return cast("Context", context)
