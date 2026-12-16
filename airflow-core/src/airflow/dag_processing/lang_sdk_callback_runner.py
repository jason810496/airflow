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
Run the callbacks of a Lang SDK Dag for the callback requests of the Dag processor.

The child that parses a callback request's file loads a Lang SDK Dag from its runtime and hands it to this
module. The SDK functions run in the runtime of the file's coordinator, which gets the request as its first
message. The Python references in the ``callback_defs`` of the Dag or the task run in the child after it.
The runtime has no Execution API client in the child, so what it reads goes through the Dag processor.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from airflow._shared.observability.metrics import stats
from airflow._shared.timezones import timezone
from airflow.configuration import conf
from airflow.dag_processing.importer_routing import get_claiming_importer
from airflow.sdk.api.datamodels._generated import (
    BundleInfo,
    DagRun,
    DagRunState,
    TaskInstance,
    TaskInstanceState,
    TIRunContext,
)
from airflow.sdk.definitions.context import CallbackMeta, CallbackSource  # noqa: SDK001
from airflow.sdk.exceptions import AirflowRuntimeError
from airflow.sdk.execution_time import task_runner
from airflow.sdk.execution_time.callback_supervisor import (
    SERDE_KWARGS_ENCODING,
    _add_xcom_pull_to_context,
    execute_callback,
)
from airflow.sdk.execution_time.comms import (
    DagCallbackStartupDetails,
    GetConnection,
    GetVariable,
    GetVariableKeys,
    GetXCom,
    TaskCallbackStartupDetails,
)
from airflow.sdk.execution_time.context import build_dag_run_context
from airflow.sdk.execution_time.coordinator import CallbackLaunchError, InvalidCoordinatorError
from airflow.sdk.serde import DATA  # noqa: SDK001
from airflow.serialization.encoders import encode_stored_callback_kwargs
from airflow.utils.helpers import prune_dict

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from typing import TypeVar

    from pydantic import BaseModel
    from structlog.typing import FilteringBoundLogger

    from airflow.callbacks.callback_requests import DagCallbackRequest, TaskCallbackRequest
    from airflow.sdk.definitions.context import Context
    from airflow.sdk.execution_time.comms import CommsDecoder
    from airflow.sdk.execution_time.coordinator import CallbackRequestLike
    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.serialization.serialized_objects import SerializedOperator

    ModelT = TypeVar("ModelT", bound=BaseModel)


class _ManagerReads:
    """One group of read-only calls a runtime makes, which the Dag processor answers from its own client."""

    def __init__(self, comms: CommsDecoder) -> None:
        self._comms = comms

    def _send(self, msg: BaseModel) -> Any:
        try:
            return self._comms.send(msg)
        except AirflowRuntimeError as e:
            return e.error


class _Connections(_ManagerReads):
    def get(self, conn_id: str) -> Any:
        return self._send(GetConnection(conn_id=conn_id))


class _Variables(_ManagerReads):
    def get(self, key: str) -> Any:
        return self._send(GetVariable(key=key))

    def keys(self, *, prefix: str | None, limit: int, offset: int) -> Any:
        return self._send(GetVariableKeys(prefix=prefix, limit=limit, offset=offset))


class _XComs(_ManagerReads):
    def get(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        key: str,
        map_index: int | None,
        include_prior_dates: bool,
        *,
        previous_iteration: bool,
        region_id: Any,
        region_index: int | None,
    ) -> Any:
        return self._send(
            GetXCom(
                dag_id=dag_id,
                run_id=run_id,
                task_id=task_id,
                key=key,
                map_index=map_index,
                include_prior_dates=include_prior_dates,
                previous_iteration=previous_iteration,
                region_id=region_id,
                region_index=region_index,
            )
        )


class _DagRuns:
    """The Dag run of the request, which is the only one the Dag processor has for a runtime."""

    def __init__(self, dag_run: DagRun | None) -> None:
        self._dag_run = dag_run

    def get_detail(self, dag_id: str, run_id: str) -> DagRun:
        if self._dag_run is None or (self._dag_run.dag_id, self._dag_run.run_id) != (dag_id, run_id):
            raise LookupError(
                f"The Dag processor serves only the Dag run of the callback, not {dag_id}/{run_id}"
            )
        return self._dag_run


class _RuntimeClient:
    """
    What a runtime hosted in the Dag processor's child can call, in place of an Execution API client.

    Connections, Variables and XCom values are read through the Dag processor. Any other call raises
    ``AttributeError``, so the runtime gets an error.
    """

    def __init__(self, comms: CommsDecoder, dag_run: DagRun | None) -> None:
        self.connections = _Connections(comms)
        self.variables = _Variables(comms)
        self.xcoms = _XComs(comms)
        self.dag_runs = _DagRuns(dag_run)


def _convert(model_class: type[ModelT], value: Any) -> ModelT:
    """Turn a model of the Execution API server into the Task SDK's copy of it."""
    return model_class.model_validate(value, from_attributes=True)


def _get_startup_fields(request: DagCallbackRequest | TaskCallbackRequest, dag_id: str, run_id: str) -> dict:
    return {
        "dag_rel_path": request.filepath,
        "bundle_info": BundleInfo(
            name=request.bundle_name, version=request.bundle_version, version_data=request.version_data
        ),
        "start_date": timezone.utcnow(),
        "dag_id": dag_id,
        "run_id": run_id,
        "sentry_integration": "",
    }


def _build_context(dag_run: DagRun | None, run_id: str, source: CallbackSource, **extra: Any) -> Context:
    """Build the context of a Python reference: what Python builds from the Dag run, and no Dag or task keys."""
    context: dict[str, Any] = (
        dict(build_dag_run_context(dag_run, multi_team=conf.getboolean("core", "multi_team")))
        if dag_run is not None
        else {"run_id": run_id}
    )
    context.update(extra)
    context["callback"] = CallbackMeta(source=source)
    return cast("Context", context)


def _run_sdk_functions(
    dag: SerializedDAG, startup: CallbackRequestLike, dag_run: DagRun | None, log: FilteringBoundLogger
) -> str | None:
    """Run the SDK functions of *startup* in the runtime; return why they failed, or ``None``."""
    try:
        if (importer := get_claiming_importer(dag.fileloc, startup.bundle_info.name)) is None:
            raise CallbackLaunchError(f"No coordinator Dag importer claims {dag.fileloc}")
        try:
            coordinator = importer.get_parsing_coordinator()
        except InvalidCoordinatorError as e:
            raise CallbackLaunchError(str(e)) from e
        result = coordinator.execute_callback(
            request=startup,
            client=_RuntimeClient(task_runner.SUPERVISOR_COMMS, dag_run),  # type: ignore[arg-type]
            logger=log,
            subprocess_logs_to_stdout=False,
        )
    except CallbackLaunchError as e:
        return str(e)
    return result.error


def _run_python_references(
    entries: Sequence[dict[str, Any]], context: Context, dag_rel_path: str, log: FilteringBoundLogger
) -> int:
    """Run the Python references in order, and return how many raised."""
    failed = 0
    for entry in entries:
        data = entry[DATA]
        kwargs = {**encode_stored_callback_kwargs(data.get("kwargs") or {}), "context": context}
        _add_xcom_pull_to_context(kwargs)
        success, error = execute_callback(
            callback_path=data["path"],
            callback_kwargs=kwargs,
            dag_rel_path=Path(dag_rel_path),
            bundle_path=None,
            log=log,
            callback_kwargs_encoding=SERDE_KWARGS_ENCODING,
        )
        if not success:
            log.error("A Python callback reference failed", path=data["path"], error=error)
            failed += 1
    return failed


def _run_callbacks(
    dag: SerializedDAG,
    startup: CallbackRequestLike,
    dag_run: DagRun | None,
    references: Sequence[dict[str, Any]],
    context: Context,
    log: FilteringBoundLogger,
) -> int:
    """Run the SDK functions in the runtime, then the Python references; return how many failed."""
    failed = 0
    if (error := _run_sdk_functions(dag, startup, dag_run, log)) is not None:
        log.error(
            "The runtime failed the callbacks", dag_id=startup.dag_id, run_id=startup.run_id, error=error
        )
        failed += 1
    return failed + _run_python_references(references, context, startup.dag_rel_path, log)


def execute_dag_callbacks(
    dag: SerializedDAG,
    request: DagCallbackRequest,
    log: FilteringBoundLogger,
    *,
    team_name: str | None = None,
    before_execute: Callable[[], None] | None = None,
) -> None:
    """
    Run the success or failure callbacks of a Lang SDK Dag for *request*.

    A runtime that cannot start or that fails, and a Python reference that raises, are logged and not retried.
    """
    callback_type = "on_failure_callback" if request.is_failure_callback else "on_success_callback"
    if not getattr(dag, f"has_{callback_type}"):
        log.warning("Callback requested, but dag didn't have any", dag_id=request.dag_id)
        return
    dag_run = (
        _convert(DagRun, request.context_from_server.dag_run)
        if request.context_from_server and request.context_from_server.dag_run
        else None
    )
    startup = DagCallbackStartupDetails(
        **_get_startup_fields(request, request.dag_id, request.run_id),
        dag_run=dag_run,
        state=DagRunState.FAILED if request.is_failure_callback else DagRunState.SUCCESS,
        reason=request.msg,
    )
    context = _build_context(dag_run, request.run_id, CallbackSource.DAG, reason=request.msg)
    if before_execute is not None:
        before_execute()
    log.info("Executing on_%s dag callbacks", "failure" if request.is_failure_callback else "success")
    references = (dag.callback_defs or {}).get(callback_type, [])
    if failed := _run_callbacks(dag, startup, dag_run, references, context, log):
        stats.incr(
            "dag.callback_exceptions",
            failed,
            tags=prune_dict({"dag_id": request.dag_id, "team_name": team_name}),
        )


def execute_task_callbacks(
    dag: SerializedDAG,
    task: SerializedOperator,
    request: TaskCallbackRequest,
    log: FilteringBoundLogger,
    *,
    before_execute: Callable[[], None] | None = None,
) -> None:
    """
    Run the retry or failure callbacks of a task of a Lang SDK Dag for *request*.

    A request with no callback type counts as failed. Failures are logged and not retried.
    """
    is_retry = request.task_callback_type == TaskInstanceState.UP_FOR_RETRY
    callback_type = "on_retry_callback" if is_retry else "on_failure_callback"
    ti = request.ti
    if not getattr(task, f"has_{callback_type}"):
        log.warning(
            "Callback requested but no callback found", dag_id=ti.dag_id, task_id=ti.task_id, run_id=ti.run_id
        )
        return
    ti_context = _convert(TIRunContext, request.context_from_server) if request.context_from_server else None
    sdk_ti = _convert(TaskInstance, ti)
    startup = TaskCallbackStartupDetails(
        **_get_startup_fields(request, ti.dag_id, ti.run_id),
        ti=sdk_ti,
        ti_context=ti_context,
        state=TaskInstanceState.UP_FOR_RETRY if is_retry else TaskInstanceState.FAILED,
        error=request.msg,
    )
    dag_run = ti_context.dag_run if ti_context is not None else None
    context = _build_context(
        dag_run,
        ti.run_id,
        CallbackSource.TASK,
        ti=sdk_ti,
        task_instance=sdk_ti,
        exception=Exception(request.msg) if request.msg else None,
    )
    if before_execute is not None:
        before_execute()
    log.info("Executing %s task callbacks", callback_type, task_id=ti.task_id, ti_id=str(ti.id))
    _run_callbacks(dag, startup, dag_run, (task.callback_defs or {}).get(callback_type, []), context, log)
