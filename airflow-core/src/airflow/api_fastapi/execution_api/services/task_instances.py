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
"""Business logic backing the task-instance execution routes."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.api_fastapi.execution_api.datamodels.asset import AssetProfile
from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
    TaskAssets,
    TaskParam,
    TaskParamSource,
)
from airflow.serialization.definitions.assets import (
    SerializedAsset,
    SerializedAssetAlias,
    SerializedAssetNameRef,
    SerializedAssetUriRef,
)
from airflow.serialization.definitions.mappedoperator import is_mapped
from airflow.serialization.definitions.notset import is_arg_set
from airflow.serialization.serialized_objects import BaseSerialization

if TYPE_CHECKING:
    from collections.abc import Iterable

    from sqlalchemy.orm import Session

    from airflow.models.dagbag import DBDagBag
    from airflow.serialization.definitions.param import SerializedParam
    from airflow.serialization.serialized_objects import SerializedOperator


_LEGACY_BINDING_KINDS = frozenset({"xcom", "literal"})

ARG_BINDINGS_NEED_NEWER_CLIENT_MESSAGE = (
    "The task's arguments need a client at Execution API version 2027-02-28 or later"
)

TASK_ASSETS_NEED_NEWER_CLIENT_MESSAGE = (
    "The task's outlets need a client at Execution API version 2027-02-28 or later"
)


def client_supports_arg_bindings() -> bool:
    """
    Whether the request's negotiated API version can receive ``arg_bindings``.

    Clients on older versions never see the field (the version migration strips it from
    the response), so the derivation must not run for them.

    Rather than comparing the negotiated version by date, we check the
    ``VersionChangeWithSideEffects`` subclass's ``is_applied`` flag; see
    https://docs.cadwyn.dev/concepts/version_changes/#version-changes-with-side-effects
    """
    # Imported locally: the versions package transitively imports the routes, which import
    # this module, so a top-level import here would be circular.
    from airflow.api_fastapi.execution_api.versions.v2026_10_30 import AddArgBindingsToTIRunContext

    return AddArgBindingsToTIRunContext.is_applied


def client_supports_mapped_arg_bindings() -> bool:
    """Whether the request's negotiated API version can receive the bindings of a mapped stub task."""
    # Imported locally for the same circular import as in client_supports_arg_bindings.
    from airflow.api_fastapi.execution_api.versions.v2027_02_28 import AddMappedStubArgBindings

    return AddMappedStubArgBindings.is_applied


def client_supports_provider_operator() -> bool:
    """Whether the request's negotiated API version can receive ``provider_operator``."""
    # Imported locally for the same circular import as in client_supports_arg_bindings.
    from airflow.api_fastapi.execution_api.versions.v2027_02_28 import AddProviderOperatorToTIRunContext

    return AddProviderOperatorToTIRunContext.is_applied


def client_supports_task_assets() -> bool:
    """Whether the request's negotiated API version can receive ``task_assets``."""
    # Imported locally for the same circular import as in client_supports_arg_bindings.
    from airflow.api_fastapi.execution_api.versions.v2027_02_28 import AddTaskAssetsToTIRunContext

    return AddTaskAssetsToTIRunContext.is_applied


def get_task(dag_bag: DBDagBag, ti: Any, *, session: Session) -> SerializedOperator | None:
    """Return the task of *ti* from its Dag version, or ``None`` if it cannot be found."""
    if ti.dag_version_id is None:
        return None
    if (dag := dag_bag.get_dag(ti.dag_version_id, session=session)) is None:
        return None
    return dag.task_dict.get(ti.task_id)


def get_arg_bindings(task: SerializedOperator) -> list | None:
    """
    Return the TaskFlow arg spec of *task* as its serialized Dag stores it, if it is a stub task.

    Nothing is resolved here: the supervisor and its sidecar read each binding for the map index at
    hand. A task whose spec the request's client cannot read gets ``None``, since ``ti_run`` fails it
    before it starts.
    """
    if not task.is_stub or bindings_need_newer_client(task):
        return None
    return task.arg_bindings


def bindings_need_newer_client(task: SerializedOperator) -> bool:
    """
    Whether *task* is a stub whose arg spec the request's client cannot read.

    That is every mapped stub with a spec, whose parameters are ``param`` or ``kwargs`` entries, and an
    unmapped stub holding any kind besides ``xcom`` and ``literal``, such as the ``sequence`` of a reduce
    or of a loop task read from outside its loop.
    A mapped stub with no spec has nothing to send and runs as before.
    """
    if not task.is_stub or client_supports_mapped_arg_bindings() or not (bindings := task.arg_bindings):
        return False
    return is_mapped(task) or any(entry.get("kind") not in _LEGACY_BINDING_KINDS for entry in bindings)


def get_newer_client_requirement(task: SerializedOperator) -> tuple[str, str] | None:
    """
    Return the error reason and message for a stub *task* the request's client cannot run, if any.

    ``ti_run`` fails such a task before it starts, so it never runs with less than it declares.
    """
    if bindings_need_newer_client(task):
        return "arg_bindings_need_newer_client", ARG_BINDINGS_NEED_NEWER_CLIENT_MESSAGE
    if outlets_need_newer_client(task):
        return "task_assets_need_newer_client", TASK_ASSETS_NEED_NEWER_CLIENT_MESSAGE
    return None


def outlets_need_newer_client(task: SerializedOperator) -> bool:
    """
    Whether *task* is a stub that declares outlets the request's client cannot report.

    A client without ``task_assets`` never learns the outlets, so the task would finish without its asset
    events. A stub that declares only inlets still runs.
    """
    return task.is_stub and not client_supports_task_assets() and bool(_to_asset_profiles(task.outlets))


def get_task_assets(task: SerializedOperator) -> TaskAssets:
    """
    Return the inlets, outlets and schedule assets of *task*, as its serialized Dag stores them.

    No URI handler runs here: the Dag processor normalized the URIs before it stored the Dag.
    """
    schedule_assets: dict[Any, AssetProfile] = {}
    if task.dag is not None:
        for key, asset in task.dag.timetable.asset_condition.iter_assets():
            schedule_assets[key] = asset.asprofile()
    return TaskAssets(
        inlets=_to_asset_profiles(task.inlets),
        outlets=_to_asset_profiles(task.outlets),
        schedule_assets=list(schedule_assets.values()),
    )


def _to_asset_profiles(items: Iterable[Any]) -> list[AssetProfile]:
    profiles = []
    for item in items:
        # A serialized mapped task keeps the assets of its partial arguments encoded.
        obj = BaseSerialization.deserialize(item) if isinstance(item, dict) else item
        if isinstance(obj, SerializedAsset):
            profiles.append(obj.asprofile())
        elif isinstance(obj, SerializedAssetNameRef):
            profiles.append(AssetProfile(name=obj.name, type="AssetNameRef"))
        elif isinstance(obj, SerializedAssetUriRef):
            profiles.append(AssetProfile(uri=obj.uri, type="AssetUriRef"))
        elif isinstance(obj, SerializedAssetAlias):
            profiles.append(AssetProfile(name=obj.name, type="AssetAlias"))
    return profiles


def get_provider_operator(task: SerializedOperator) -> dict[str, Any] | None:
    """
    Return the provider operator *task* runs, or ``None`` if it runs none.

    The arguments are the bindings of the serialized Dag, unresolved. ``downstream_task_ids`` covers
    every task of the Dag, so the worker can rebuild the Dag's shape around the operator.
    """
    if task.operator_kwargs is None or task.dag is None:
        return None
    return {
        "classpath": f"{task._task_module}.{task.task_type}",
        "kwargs": task.operator_kwargs,
        "downstream_task_ids": {
            task_id: sorted(other.downstream_task_ids) for task_id, other in task.dag.task_dict.items()
        },
    }


def get_needs_mapped_length(task: SerializedOperator) -> bool:
    """Whether a mapped task expands over the return value of *task*, which is not mapped itself."""
    return not is_mapped(task) and any(task.iter_mapped_dependants())  # type: ignore[union-attr]


def get_execution_timeout(task: SerializedOperator) -> float | None:
    """
    Return the ``execution_timeout`` of *task* in seconds, or ``None`` if it sets none.

    The value is sent as it is, so a runtime handles it the way the Python task runner does: zero
    means no timeout, and a negative one has already elapsed.
    """
    if task.execution_timeout is None:
        return None
    return task.execution_timeout.total_seconds()


def get_callback_defs(task: SerializedOperator) -> dict[str, list[dict[str, Any]]] | None:
    """
    Return the Python references of the callbacks of *task*, as its serialized Dag stores them.

    ``None`` when it has none. The entries are not decoded: the supervisor builds each callback itself.
    """
    return task.callback_defs or None


def get_params(task: SerializedOperator) -> dict[str, TaskParam] | None:
    """
    Return the params of *task* as its serialized Dag stores them, or ``None`` if it has none.

    A required param, which has no default, is sent with ``required`` set and no value. Nothing is
    merged or validated here: the worker does that, since only it reads ``dag_run_conf_overrides_params``.

    :raises pydantic.ValidationError: A default or schema is not JSON, which a Python stub can have.
    """
    if not task.params:
        return None
    return {name: _to_task_param(param) for name, param in task.params.items()}


def _to_task_param(param: SerializedParam) -> TaskParam:
    required = not is_arg_set(param.value)
    return TaskParam(
        **({} if required else {"value": param.value}),
        required=required,
        description=param.description,
        json_schema=param.schema,
        source=TaskParamSource(param.source) if param.source else None,
    )
