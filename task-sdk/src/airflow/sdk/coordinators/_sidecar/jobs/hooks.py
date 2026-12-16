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
The listener job of the Python sidecar, for the tasks of a Dag definition that a language SDK runtime runs.

A runtime has no listener API, so listeners stay Python. The supervisor calls the sidecar where a Python task
runner calls its listeners, and the sidecar calls the same hooks on the listeners that plugins register. A
listener reads a ``RuntimeTaskInstance``, which the sidecar builds from the task's own description that the
runtime sent as ``TaskStarted``: a placeholder task in a placeholder Dag, with no code of its own.

The supervisor calls the sidecar for every task of a Dag definition, so the sidecar is the one that loads the
listener plugins, and it answers a hook at once, building nothing, when no plugin registers a listener.

A hook never fails the task. One that raises or runs past its timeout is logged and answered with an empty reply.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal, cast

from pydantic import AwareDatetime, BaseModel, Field, JsonValue, field_validator

from airflow.sdk.api.datamodels._generated import AssetProfile, TaskInstance, TaskInstanceState, TIRunContext
from airflow.sdk.bases.operator import DEFAULT_OWNER, BaseOperator
from airflow.sdk.bases.timetable import BaseTimetable
from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallError
from airflow.sdk.definitions.asset import (
    Asset,
    AssetAlias,
    AssetAliasEvent,
    AssetNameRef,
    AssetUniqueKey,
    AssetUriRef,
)
from airflow.sdk.definitions.dag import DAG
from airflow.sdk.execution_time.comms import TaskStarted  # noqa: TC001

if TYPE_CHECKING:
    from airflow.sdk.coordinators._sidecar.context import SidecarContext
    from airflow.sdk.execution_time.context import OutletEventAccessors
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance


class ListenerHookError(SidecarCallError):
    """A listener hook failed in the Python sidecar, or was never answered."""


class HookDone(BaseModel):
    """The reply to a hook call. A listener hook returns nothing."""


class SidecarHookCall(SidecarCall[HookDone]):
    """
    A call for the sidecar to run one hook of its listeners, within ``timeout_seconds``.

    A hook that fails or runs past its timeout answers an empty reply, since a listener must not fail a task.
    """

    timeout_seconds: float = Field(gt=0, allow_inf_nan=False)
    error_type = ListenerHookError

    def get_timeout(self) -> float:
        return self.timeout_seconds

    def get_fallback(self, error: str) -> HookDone | None:
        return HookDone()


class OnStarting(SidecarHookCall):
    """Call ``on_starting``, as a task runner does before it runs a task."""

    type: Literal["OnStarting"] = "OnStarting"


class BeforeStopping(SidecarHookCall):
    """Call ``before_stopping``, as a task runner does when it has run a task."""

    type: Literal["BeforeStopping"] = "BeforeStopping"


class TaskInstanceHookCall(SidecarHookCall):
    """
    A hook that gets the task instance, which the sidecar builds from ``started``.

    ``ti_context`` is the run context of the task instance, which gives the Dag run to its template context.
    """

    ti: TaskInstance
    ti_context: TIRunContext = Field(repr=False)
    start_date: AwareDatetime
    dag_rel_path: str
    """The path of the Dag file in its bundle, which the placeholder Dag has as its file location."""
    started: TaskStarted = Field(repr=False)

    @field_validator("ti", mode="before")
    @classmethod
    def _read_the_workloads_model(cls, value: Any) -> Any:
        """Take the worker's ``TaskInstanceDTO``, which has these fields but is another class."""
        if isinstance(value, BaseModel) and not isinstance(value, TaskInstance):
            return value.model_dump()
        return value


class OnTaskInstanceRunning(TaskInstanceHookCall):
    """Call ``on_task_instance_running`` for a task instance that has started."""

    type: Literal["OnTaskInstanceRunning"] = "OnTaskInstanceRunning"


class _EndedTaskInstanceHookCall(TaskInstanceHookCall):
    end_date: AwareDatetime


class OnTaskInstanceSuccess(_EndedTaskInstanceHookCall):
    """Call ``on_task_instance_success``. ``outlet_events`` are the events that the task reported."""

    outlet_events: list[dict[str, JsonValue]] = Field(default_factory=list, repr=False)
    type: Literal["OnTaskInstanceSuccess"] = "OnTaskInstanceSuccess"


class OnTaskInstanceFailed(_EndedTaskInstanceHookCall):
    """Call ``on_task_instance_failed`` for a failed task instance, or one that goes up for retry."""

    state: Literal[TaskInstanceState.FAILED, TaskInstanceState.UP_FOR_RETRY]
    error: str | None = Field(default=None, repr=False)
    type: Literal["OnTaskInstanceFailed"] = "OnTaskInstanceFailed"


class OnTaskInstanceSkipped(_EndedTaskInstanceHookCall):
    """Call ``on_task_instance_skipped`` for a task instance that skipped itself."""

    type: Literal["OnTaskInstanceSkipped"] = "OnTaskInstanceSkipped"


class _PlaceholderTimetable(BaseTimetable):
    """
    The timetable of a placeholder Dag. It keeps what the SDK serialized, which is all a listener reads of it.

    A listener reads ``serialize()`` and ``summary``, as it does of the timetable of a Python Dag.
    """

    can_be_scheduled = False

    def __init__(self, serialized: dict[str, JsonValue]) -> None:
        self._serialized = serialized

    def serialize(self) -> dict[str, JsonValue]:
        return cast("dict[str, JsonValue]", self._serialized.get("__var", self._serialized))

    @property
    def summary(self) -> str:
        """Return the summary that the core timetable gives, or the class name where core cannot decode it."""
        try:
            from airflow.serialization.decoders import decode_timetable  # noqa: SDK002

            return str(decode_timetable(self._serialized).summary)
        except Exception:
            return str(self._serialized.get("__type") or "").rpartition(".")[2] or "Unknown"


class _PlaceholderDag(DAG):
    """The Dag of a placeholder task. It has the owner that its SDK gave it, not one derived from its tasks."""

    declared_owner: str | None = None

    @property
    def owner(self) -> str:
        return self.declared_owner or super().owner


class _PlaceholderOperator(BaseOperator):
    """The task of a placeholder Dag, whose type is the one that the runtime reported. It never runs."""

    template_fields = ()
    template_ext = ()
    reported_task_type: str = "Task"

    @property
    def task_type(self) -> str:
        return self.reported_task_type

    def execute(self, context):
        raise RuntimeError(f"Task {self.task_id!r} only stands in for a listener, and does not run here")


router = SidecarRouter()
"""Calls the hooks of the task instance listeners."""


@router.handles(OnStarting)
def on_starting(call: OnStarting, ctx: SidecarContext) -> HookDone:
    from airflow.sdk.execution_time.task_runner import TaskRunnerMarker

    ctx.get_listener_manager().hook.on_starting(component=TaskRunnerMarker())
    return HookDone()


@router.handles(BeforeStopping)
def before_stopping(call: BeforeStopping, ctx: SidecarContext) -> HookDone:
    from airflow.sdk.execution_time.task_runner import TaskRunnerMarker

    ctx.get_listener_manager().hook.before_stopping(component=TaskRunnerMarker())
    return HookDone()


@router.handles(OnTaskInstanceRunning)
def on_running(call: OnTaskInstanceRunning, ctx: SidecarContext) -> HookDone:
    if not ctx.get_listener_manager().has_listeners:
        return HookDone()
    ti = _build_task_instance(call, TaskInstanceState.RUNNING)
    ctx.get_listener_manager().hook.on_task_instance_running(
        previous_state=TaskInstanceState.QUEUED, task_instance=ti
    )
    return HookDone()


@router.handles(OnTaskInstanceSuccess)
def on_success(call: OnTaskInstanceSuccess, ctx: SidecarContext) -> HookDone:
    if not ctx.get_listener_manager().has_listeners:
        return HookDone()
    ti = _build_task_instance(call, TaskInstanceState.SUCCESS, end_date=call.end_date)
    if call.outlet_events:
        _add_outlet_events(ti.get_template_context()["outlet_events"], call.outlet_events)
    ctx.get_listener_manager().hook.on_task_instance_success(
        previous_state=TaskInstanceState.RUNNING, task_instance=ti
    )
    return HookDone()


@router.handles(OnTaskInstanceFailed)
def on_failed(call: OnTaskInstanceFailed, ctx: SidecarContext) -> HookDone:
    if not ctx.get_listener_manager().has_listeners:
        return HookDone()
    ti = _build_task_instance(call, call.state, end_date=call.end_date)
    ctx.get_listener_manager().hook.on_task_instance_failed(
        previous_state=TaskInstanceState.RUNNING, task_instance=ti, error=call.error
    )
    return HookDone()


@router.handles(OnTaskInstanceSkipped)
def on_skipped(call: OnTaskInstanceSkipped, ctx: SidecarContext) -> HookDone:
    if not ctx.get_listener_manager().has_listeners:
        return HookDone()
    ti = _build_task_instance(call, TaskInstanceState.SKIPPED, end_date=call.end_date)
    ctx.get_listener_manager().hook.on_task_instance_skipped(
        previous_state=TaskInstanceState.RUNNING, task_instance=ti
    )
    return HookDone()


def _build_task_instance(
    call: TaskInstanceHookCall, state: TaskInstanceState, *, end_date: AwareDatetime | None = None
) -> RuntimeTaskInstance:
    """Return the task instance that a listener gets, of a placeholder task that the runtime described."""
    from airflow.sdk.execution_time.context import set_current_team_name
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

    set_current_team_name(call.ti_context.dag_run.team_name)
    return RuntimeTaskInstance.model_construct(
        **call.ti.model_dump(exclude_unset=True),
        task=_build_task(call.ti, call.started, call.dag_rel_path),
        bundle_instance=None,
        _ti_context_from_server=call.ti_context,
        max_tries=call.ti_context.max_tries,
        start_date=call.start_date,
        end_date=end_date,
        state=state,
    )


def _build_task(ti: TaskInstance, started: TaskStarted, dag_rel_path: str) -> BaseOperator:
    dag = _PlaceholderDag(
        ti.dag_id, schedule=_PlaceholderTimetable(started.dag.timetable), tags=started.dag.tags
    )
    dag.declared_owner = started.dag.owner
    dag.fileloc = dag.relative_fileloc = dag_rel_path
    with dag:
        task = _PlaceholderOperator(
            task_id=ti.task_id,
            inlets=[_to_asset(profile) for profile in started.inlets],
            outlets=[_to_asset(profile) for profile in started.outlets],
            map_index_template=started.map_index_template,
            owner=started.owner or DEFAULT_OWNER,
        )
    task.reported_task_type = started.task_type
    return task


def _to_asset(profile: AssetProfile) -> Asset | AssetAlias | AssetNameRef | AssetUriRef:
    fields = profile.model_dump(exclude_none=True, exclude={"type"})
    match profile.type:
        case "Asset":
            return Asset(**fields)
        case "AssetAlias":
            return AssetAlias(**fields)
        case "AssetNameRef":
            return AssetNameRef(**fields)
        case "AssetUriRef":
            return AssetUriRef(**fields)
    raise ValueError(
        f"{profile.type!r} is not the type of an asset: Asset, AssetAlias, AssetNameRef or AssetUriRef"
    )


def _add_outlet_events(accessors: OutletEventAccessors, events: list[dict[str, JsonValue]]) -> None:
    """Record ``events`` in ``accessors``, as the task code of a Python task records them."""
    for event in events:
        extra = cast("dict[str, JsonValue]", event.get("extra") or {})
        destination = AssetUniqueKey(**cast("dict[str, str]", event["dest_asset_key"]))
        if (alias_name := event.get("source_alias_name")) is not None:
            accessors[AssetAlias(name=str(alias_name))].asset_alias_events.append(
                AssetAliasEvent(
                    source_alias_name=str(alias_name),
                    dest_asset_key=destination,
                    dest_asset_extra=cast("dict[str, JsonValue]", event.get("dest_asset_extra") or {}),
                    extra=extra,
                )
            )
            continue
        accessor = accessors[destination.to_asset()]
        accessor.extra.update(extra)
        if (partition_key := event.get("partition_key")) is not None:
            accessor.partition_keys.add(str(partition_key))
