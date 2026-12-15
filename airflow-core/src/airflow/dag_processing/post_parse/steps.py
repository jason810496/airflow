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
from __future__ import annotations

import dataclasses
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Protocol

from airflow import settings
from airflow._shared.timezones.timezone import parse_timezone
from airflow.dag_processing.dag_result_checks import check_dag_result_tasks
from airflow.dag_processing.dagbag import _get_bundle_team_name, _validate_executor_fields
from airflow.dag_processing.loop_checks import normalize_loops
from airflow.dag_processing.mapped_task_checks import check_mapped_tasks
from airflow.dag_processing.post_parse.assets import (
    complete_asset,
    iter_declared_assets,
    iter_watcher_triggers,
    read_asset_key,
)
from airflow.dag_processing.post_parse.builders import (
    build_mapper,
    build_timetable,
    is_stored_form,
    iter_partition_mappers,
    iter_plugin_mappers,
    iter_plugin_timetables,
)
from airflow.dag_processing.post_parse.callbacks import (
    DeclaredAlert,
    PythonCallback,
    PythonReference,
    iter_declared_callbacks,
    read_deadline_alerts,
)
from airflow.dag_processing.post_parse.context import SidecarRequestFailed
from airflow.dag_processing.setup_teardown_checks import check_setup_teardown
from airflow.models.pool import Pool
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuildAsyncCallbackRef,
    BuildDeadlineReferenceRef,
    BuildPartitionMapperRef,
    BuildSyncCallbackRef,
    BuildTimetableRef,
    BuildWatcherTrigger,
    BuiltCallback,
    BuiltDeadlineReference,
    BuiltPartitionMapper,
    BuiltTimetable,
    BuiltWatcherTrigger,
    NormalizeAssetUri,
    NormalizedAssetUri,
    SidecarRequest,
)
from airflow.sdk.serde import serialize  # noqa: SDK001
from airflow.serialization.dag_dependency import DagDependency
from airflow.serialization.decoders import decode_partition_mapper, decode_timetable
from airflow.serialization.encoders import encode_deadline_reference, encode_timetable
from airflow.serialization.enums import Encoding
from airflow.serialization.serialized_objects import (
    DagSerialization,
    OperatorSerialization,
    _DependencyDetector,
)

if TYPE_CHECKING:
    from airflow.dag_processing.post_parse.context import PostParseContext
    from airflow.serialization.definitions.dag import SerializedDAG


class RawDagStep(ABC):
    """A step on the raw Dag data, before it is validated."""

    def sidecar_requests(self, data: dict[str, Any]) -> list[SidecarRequest]:
        """
        Return what this step needs the Python sidecar to answer, read from the raw *data* alone.

        The Dag processor sends the requests of every Dag in the file in one call before any step runs, and
        the step reads each answer in ``apply`` with ``ctx.sidecar_result``. The default is no request.
        """
        return []

    @abstractmethod
    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        """Change *data* in place; an exception is the import error of this Dag."""


class SerializedDagStep(Protocol):
    """A step on a Dag that validated, with the raw data that gets stored."""

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        """
        Check *dag* and change *data* in place; an exception is the import error of this Dag.

        *dag* is *data* deserialized, so a change to *data* is not seen in *dag*.
        """


class FillConfigDefaults(RawDagStep):
    """Fill the Dag settings the runtime left unset from the Airflow config."""

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        DagSerialization.fill_config_defaults(data)


class NormalizeAssets(RawDagStep):
    """
    Give each asset the name and normalized URI a Python ``Asset`` gets, so one asset has one key in every language.

    It reads the assets a Dag schedules on and the inlets and outlets of its tasks. An SDK leaves out the name
    or the URI when it equals the other, so the step fills it from the raw one before the URI is normalized,
    as ``Asset`` does. The Python sidecar normalizes the URIs, since only it runs the URI handlers of
    providers. An asset reference keeps its raw URI, as in Python.
    """

    def sidecar_requests(self, data: dict[str, Any]) -> list[SidecarRequest]:
        requests: list[SidecarRequest] = []
        for asset in iter_declared_assets(data["dag"]):
            try:
                _, uri = read_asset_key(asset.fields)
            except ValueError as e:
                raise ValueError(f"Invalid asset at {asset.location}: {e}") from None
            requests.append(NormalizeAssetUri(uri=uri, location=f"{asset.location}/uri"))
        return requests

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        dag_id = data["dag"]["dag_id"]
        for asset in iter_declared_assets(data["dag"]):
            try:
                name, _ = read_asset_key(asset.fields)
                reply = ctx.sidecar_result(dag_id, f"{asset.location}/uri")
                if not isinstance(reply, NormalizedAssetUri):
                    raise TypeError(f"Expected a normalized URI, got {type(reply).__name__}")
                complete_asset(asset.fields, name, reply.uri)
            except (ValueError, SidecarRequestFailed) as e:
                raise type(e)(f"Invalid asset at {asset.location}: {e}") from None


class BuildPartitionMappers(RawDagStep):
    """
    Build the partition mappers of a partitioned asset schedule, with their windows and wait policies.

    An SDK writes a mapper as the import path of its class with the arguments to construct it. A built-in is
    constructed here, as the class a Python Dag uses. The Python sidecar constructs a mapper that a plugin
    registers, so no Dag author's code runs in the Dag processor, and this step decodes its answer as the Dag
    processor decodes a stored mapper.

    The data does not change. Each mapper is on ``ctx.results`` at the location it sits, for the step that
    builds the timetable.
    """

    def sidecar_requests(self, data: dict[str, Any]) -> list[SidecarRequest]:
        return [
            BuildPartitionMapperRef(import_path=ref.import_path, kwargs=ref.kwargs, location=ref.location)
            for location, envelope in iter_partition_mappers(data["dag"])
            for ref in iter_plugin_mappers(envelope, location)
        ]

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        dag_id = data["dag"]["dag_id"]

        def decode_plugin_mapper(location: str) -> Any:
            try:
                reply = ctx.sidecar_result(dag_id, location)
            except SidecarRequestFailed as e:
                raise SidecarRequestFailed(f"Invalid partition mapper at {location}: {e}") from None
            if not isinstance(reply, BuiltPartitionMapper):
                raise TypeError(f"Invalid partition mapper at {location}: got {type(reply).__name__}")
            try:
                return decode_partition_mapper(reply.envelope)
            except Exception as e:
                raise ValueError(f"Invalid partition mapper at {location}: {e!r}") from None

        for location, envelope in iter_partition_mappers(data["dag"]):
            ctx.results[(dag_id, location)] = build_mapper(envelope, location, decode_plugin_mapper)


class BuildWatcherTriggers(RawDagStep):
    """
    Build the trigger of each asset watcher in the Python sidecar, so it is stored as a Python Dag's is.

    An SDK writes a trigger as a reference to a Python class with the arguments to construct it. Only the
    sidecar imports the class, which must be a ``BaseEventTrigger``, so no user code runs in the Dag
    processor. The stored trigger is what the constructed trigger serializes to, so a wrapper such as
    ``MessageQueueTrigger`` is stored as the provider trigger it wraps.
    """

    def sidecar_requests(self, data: dict[str, Any]) -> list[SidecarRequest]:
        return [
            BuildWatcherTrigger(
                classpath=trigger.classpath,
                kwargs=trigger.kwargs,
                queue=trigger.queue,
                location=trigger.location,
            )
            for trigger in iter_watcher_triggers(data["dag"])
        ]

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        dag_id = data["dag"]["dag_id"]
        for trigger in iter_watcher_triggers(data["dag"]):
            try:
                reply = ctx.sidecar_result(dag_id, trigger.location)
                if not isinstance(reply, BuiltWatcherTrigger):
                    raise TypeError(f"Expected a built trigger, got {type(reply).__name__}")
            except (TypeError, SidecarRequestFailed) as e:
                raise type(e)(f"Invalid asset watcher at {trigger.location}: {e}") from None
            trigger.watcher["trigger"] = reply.trigger


class BuildTimetables(RawDagStep):
    """
    Replace the ``timetable`` of the Dag with the stored form of the timetable its schedule describes.

    An SDK sends a cron expression or a preset as a string, no schedule as null, and any other timetable as
    the import path of its class with the arguments to construct it. The step builds the timetable a Python Dag
    gets, as ``schedule`` does, with the Dag's own timezone for a cron expression. A built-in timetable is
    constructed here, around the partition mappers the earlier step put on the context. The Python sidecar
    constructs a timetable that a plugin registers, and this step decodes its answer as the Dag processor decodes
    a stored one. A timetable in the stored form is left as it is, for the validation to decode.
    """

    def sidecar_requests(self, data: dict[str, Any]) -> list[SidecarRequest]:
        return [
            BuildTimetableRef(import_path=ref.import_path, kwargs=ref.kwargs, location=ref.location)
            for ref in iter_plugin_timetables(data["dag"].get("timetable"))
        ]

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        dag = data["dag"]
        if "timetable" not in dag or is_stored_form(dag["timetable"]):
            return
        dag_id = dag["dag_id"]

        def mapper_at(location: str) -> Any:
            try:
                return ctx.results[(dag_id, location)]
            except KeyError:
                raise ValueError(f"Invalid timetable: no partition mapper was built at {location}") from None

        def plugin_at(location: str) -> Any:
            try:
                reply = ctx.sidecar_result(dag_id, location)
            except SidecarRequestFailed as e:
                raise SidecarRequestFailed(f"Invalid timetable at {location}: {e}") from None
            if not isinstance(reply, BuiltTimetable):
                raise TypeError(f"Invalid timetable at {location}: got {type(reply).__name__}")
            try:
                return decode_timetable(reply.envelope)
            except Exception as e:
                raise ValueError(f"Invalid timetable at {location}: {e!r}") from None

        timetable = build_timetable(
            dag["timetable"], dag_timezone=_read_timezone(dag), mapper_at=mapper_at, plugin_at=plugin_at
        )
        dag["timetable"] = encode_timetable(timetable)


class BuildCallbackDefs(RawDagStep):
    """
    Replace the ``callback_defs`` of the Dag and of its tasks with the stored form of their Python references.

    An SDK writes a reference as the path of a function or a class with the arguments to call it with. The
    Python sidecar constructs the ``SyncCallback`` a Python Dag would hold, so no Dag author's code runs in the
    Dag processor, and the step stores what it answers, in the order the SDK wrote. A type with no reference
    is left out.
    """

    def sidecar_requests(self, data: dict[str, Any]) -> list[SidecarRequest]:
        return [
            _build_request(callback)
            for declared in iter_declared_callbacks(data["dag"])
            for callbacks in declared.callbacks.values()
            for callback in callbacks
        ]

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        dag_id = data["dag"]["dag_id"]
        for declared in list(iter_declared_callbacks(data["dag"])):
            stored = {
                callback_type: [_read_built_callback(ctx, dag_id, callback) for callback in callbacks]
                for callback_type, callbacks in declared.callbacks.items()
                if callbacks
            }
            if stored:
                declared.owner["callback_defs"] = stored
            else:
                del declared.owner["callback_defs"]


class BuildDeadlineAlerts(RawDagStep):
    """
    Replace the ``deadline`` of the Dag with the alerts as a Python Dag stores them.

    Built-in references and SDK functions are built here. The Python sidecar builds a Python callback and a
    custom deadline reference, which must be a class that a plugin registers.
    """

    def sidecar_requests(self, data: dict[str, Any]) -> list[SidecarRequest]:
        requests: list[SidecarRequest] = []
        for alert in read_deadline_alerts(data["dag"]):
            if isinstance(alert.reference, PythonReference):
                requests.append(
                    BuildDeadlineReferenceRef(
                        path=alert.reference.path,
                        kwargs=alert.reference.kwargs,
                        location=alert.reference.location,
                    )
                )
            if isinstance(alert.callback, PythonCallback):
                requests.append(_build_request(alert.callback))
        return requests

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        dag = data["dag"]
        if alerts := read_deadline_alerts(dag):
            dag["deadline"] = [self._encode(alert, ctx, dag["dag_id"]) for alert in alerts]

    @staticmethod
    def _encode(alert: DeclaredAlert, ctx: PostParseContext, dag_id: str) -> dict[str, Any]:
        reference = alert.reference
        if isinstance(reference, PythonReference):
            try:
                reply = ctx.sidecar_result(dag_id, reference.location)
                if not isinstance(reply, BuiltDeadlineReference):
                    raise TypeError(f"Expected a built reference, got {type(reply).__name__}")
            except (TypeError, SidecarRequestFailed) as e:
                raise type(e)(f"Invalid deadline reference at {reference.location}: {e}") from None
            encoded_reference = reply.reference
        else:
            encoded_reference = encode_deadline_reference(reference)
        callback = alert.callback
        return {
            "name": alert.name,
            "reference": encoded_reference,
            "interval": serialize(alert.interval),
            "callback": (
                _read_built_callback(ctx, dag_id, callback)
                if isinstance(callback, PythonCallback)
                else serialize(callback)
            ),
        }


def _build_request(callback: PythonCallback) -> SidecarRequest:
    if callback.is_async:
        return BuildAsyncCallbackRef(
            path=callback.path, kwargs=callback.kwargs, queue=callback.queue, location=callback.location
        )
    return BuildSyncCallbackRef(
        path=callback.path,
        kwargs=callback.kwargs,
        executor=callback.executor,
        queue=callback.queue,
        location=callback.location,
    )


def _read_built_callback(ctx: PostParseContext, dag_id: str, callback: PythonCallback) -> dict[str, Any]:
    try:
        reply = ctx.sidecar_result(dag_id, callback.location)
        if not isinstance(reply, BuiltCallback):
            raise TypeError(f"Expected a built callback, got {type(reply).__name__}")
    except (TypeError, SidecarRequestFailed) as e:
        raise type(e)(f"Invalid callback at {callback.location}: {e}") from None
    return reply.callback


def _read_timezone(dag: dict[str, Any]) -> Any:
    """Return the timezone the Dag sets, which is UTC for an SDK that has none to set."""
    if (timezone := dag.get("timezone")) is None:
        return settings.TIMEZONE
    try:
        if isinstance(timezone, bool) or not isinstance(timezone, (str, int)):
            raise ValueError
        return parse_timezone(timezone)
    except ValueError:
        raise ValueError(f"Invalid timezone of the Dag: {timezone!r}") from None


class ApplyTeamRules(SerializedDagStep):
    """
    Check each task's executor and move tasks in the default pool to the team's, as the Dag bag does.

    The bundle's team owns the Dag.

    :raises UnknownExecutorException: if a task's executor is not available to the team or globally.
    """

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        _validate_executor_fields(dag, ctx.bundle_name)
        if not (team_name := _get_bundle_team_name(ctx.bundle_name)):
            return
        tasks = {task.task_id: task for task in dag.tasks}
        for encoded in data["dag"]["tasks"]:
            task_data = encoded[Encoding.VAR]
            if tasks[task_data["task_id"]].pool != Pool.DEFAULT_POOL_NAME:
                continue
            # A mapped task reads its pool from its partial kwargs first.
            target = task_data.setdefault("partial_kwargs", {}) if task_data.get("_is_mapped") else task_data
            target["pool"] = Pool.get_default_team_pool_name(team_name)


class NormalizeLoops(SerializedDagStep):
    """Refuse a loop core cannot run and make each loop's gate its only way out."""

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        normalize_loops(data, dag)


class CheckSetupTeardown(SerializedDagStep):
    """Refuse a setup or teardown task Airflow cannot run as Python would."""

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        check_setup_teardown(dag)


class CheckDagResultTasks(SerializedDagStep):
    """Refuse a Dag result task that does not push its return value."""

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        check_dag_result_tasks(dag)


class CheckMappedTasks(SerializedDagStep):
    """Apply the rules a Python Dag gets to the mapped tasks and the arguments that bind to them."""

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        check_mapped_tasks(data, dag)


class DeriveDagDependencies(SerializedDagStep):
    """
    Add the dependencies of the Dag's assets to the ones the SDK wrote.

    It runs the detectors Python runs when it serializes a Dag, on the normalized assets of the schedule and
    of the task outlets.
    """

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        derived = [
            *_DependencyDetector.detect_dag_dependencies(dag),
            *(dep for task in dag.tasks for dep in OperatorSerialization.detect_dependencies(task)),
        ]
        written = [DagDependency(**dep) for dep in data["dag"].get("dag_dependencies") or ()]
        unique = {(d.source, d.target, d.dependency_type, d.dependency_id): d for d in [*derived, *written]}
        data["dag"]["dag_dependencies"] = [dataclasses.asdict(dep) for dep in sorted(unique.values())]


# Run in list order. A step appended to a list runs after the built-in ones.
PRE_VALIDATE_STEPS: list[RawDagStep] = [
    FillConfigDefaults(),
    NormalizeAssets(),
    BuildPartitionMappers(),
    BuildWatcherTriggers(),
    BuildTimetables(),
    BuildCallbackDefs(),
    BuildDeadlineAlerts(),
]
POST_VALIDATE_STEPS: list[SerializedDagStep] = [
    ApplyTeamRules(),
    NormalizeLoops(),
    CheckSetupTeardown(),
    CheckDagResultTasks(),
    CheckMappedTasks(),
    DeriveDagDependencies(),
]
