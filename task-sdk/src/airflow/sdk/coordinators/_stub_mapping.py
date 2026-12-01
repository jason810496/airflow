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
Resolve a mapped stub task's arguments in the supervisor's Python sidecar (ADR-0016).

The sidecar resolves the task with the Task SDK's expand-input resolution, the code a Python task
resolves itself with, and tells the runtime what each argument resolved to. It renders no templates,
so a ``partial()`` literal stays literal, as it does for an unmapped stub.
"""

from __future__ import annotations

import inspect
import json
from collections.abc import Collection, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

import structlog
from pydantic import BaseModel, JsonValue, field_validator, model_validator

from airflow.sdk.api.datamodels._generated import BundleInfo, TaskInstance, TIRunContext
from airflow.sdk.definitions._internal.mixins import ResolveMixin
from airflow.sdk.exceptions import AirflowSkipException
from airflow.sdk.execution_time.comms import (
    ArgBindingsFailed,
    ArgBindingsResult,
    GetTICount,
    GetXCom,
    GetXComCount,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    UnsetSafeMessage,
)
from airflow.sdk.execution_time.lazy_sequence import LazyXComSequence

if TYPE_CHECKING:
    from typing import Self

    from airflow.sdk.api.datamodels._generated import TaskArgBinding
    from airflow.sdk.definitions.context import Context
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

log = structlog.get_logger(logger_name="coordinators.stub_mapping")

SPREAD_NAME = "**"
"""The name of a ``spread`` binding, whose dict fills several parameters."""


class ArgResolutionError(ValueError):
    """A stub task's argument has no value at this map index."""


class BindingsMismatchError(ArgResolutionError):
    """The task's parameters disagree with its stored bindings, which a retry resolves the same way."""


class ResolveTaskArgs(UnsetSafeMessage):
    """
    Supervisor to sidecar: resolve this instance's arguments.

    It dumps with ``exclude_unset=True`` unless told otherwise, so ``ti_context.arg_bindings`` keeps a
    ``default`` of ``null``.
    """

    type: Literal["ResolveTaskArgs"] = "ResolveTaskArgs"
    ti: TaskInstance
    ti_context: TIRunContext

    bundle_info: BundleInfo | None = None
    dag_rel_path: str | None = None
    """A Python Dag with stub TaskHandler: where to import the Dag file from, as in ``StartupDetails``."""

    dag: dict[str, JsonValue] | None = None
    """A Dag definition: the serialized Dag its runtime sent."""

    @field_validator("ti", "bundle_info", mode="before")
    @classmethod
    def _read_the_workloads_models(cls, value: Any) -> Any:
        """Take the worker's ``TaskInstanceDTO`` and ``BundleInfo``, which have these fields but are other classes."""
        if isinstance(value, BaseModel) and not isinstance(value, (TaskInstance, BundleInfo)):
            return value.model_dump()
        return value

    @model_validator(mode="after")
    def _check_where_the_task_comes_from(self) -> Self:
        in_file = (self.bundle_info is not None) + (self.dag_rel_path is not None)
        if in_file == 1:
            raise ValueError("bundle_info and dag_rel_path come together")
        if (in_file == 2) == (self.dag is not None):
            raise ValueError(
                "Give either the Dag file as bundle_info and dag_rel_path, or the serialized dag"
            )
        return self

    def model_dump(self, **kwargs: Any) -> dict[str, Any]:  # type: ignore[override]
        return super().model_dump(**{"exclude_unset": True, **kwargs})


class ResolveTaskArgsHandler:
    """The job of the Python sidecar that resolves a mapped stub task's arguments."""

    calls: ClassVar[tuple[type[BaseModel], ...]] = (ResolveTaskArgs,)
    replies: ClassVar[tuple[type[BaseModel], ...]] = (ArgBindingsResult, ArgBindingsFailed)
    # Resolving reads XComs and counts task instances, as a Python task does. The API client answers an XCom
    # read with the stored row, so the supervisor never calls back into a sidecar that is busy resolving.
    requests: ClassVar[tuple[type[BaseModel], ...]] = (
        GetXCom,
        GetXComCount,
        GetXComSequenceItem,
        GetXComSequenceSlice,
        GetTICount,
    )

    @classmethod
    def build_failure(cls, call: BaseModel, error: str) -> ArgBindingsFailed:
        return ArgBindingsFailed(outcome="fail", error=error)

    def handle(self, call: ResolveTaskArgs) -> ArgBindingsResult | ArgBindingsFailed:
        return resolve_task_args(call)


def should_resolve_bindings(ti: TaskInstance, arg_bindings: Iterable[TaskArgBinding] | None) -> bool:
    """Whether the sidecar resolves *arg_bindings*, which it does for every mapped instance that has any."""
    return ti.map_index is not None and ti.map_index >= 0 and bool(arg_bindings)


def resolve_task_args(request: ResolveTaskArgs) -> ArgBindingsResult | ArgBindingsFailed:
    """Resolve the arguments *request* asks for, or say how to end the task when they cannot be."""
    try:
        entries = _resolve_request(request)
        return ArgBindingsResult.model_validate({"bindings": entries})
    except AirflowSkipException as e:
        return ArgBindingsFailed(outcome="skip", error=str(e))
    except BindingsMismatchError as e:
        return ArgBindingsFailed(outcome="fail_without_retry", error=str(e))
    except Exception as e:
        log.exception("Failed to resolve the task's arguments", task_id=request.ti.task_id)
        return ArgBindingsFailed(outcome="fail", error=f"{type(e).__name__}: {e}")


def _resolve_request(request: ResolveTaskArgs) -> list[dict[str, Any]]:
    if request.dag is not None:
        from airflow.sdk.coordinators._dag_definition_mapping import resolve_dag_definition_bindings

        return resolve_dag_definition_bindings(request.ti, request.ti_context, request.dag)
    if request.bundle_info is None or request.dag_rel_path is None:
        raise ValueError("A Python Dag's task needs its bundle and Dag file to be resolved")
    from airflow.sdk.execution_time.task_runner import load_dag_task

    task = load_dag_task(request.bundle_info, request.dag_rel_path, request.ti.dag_id, request.ti.task_id)
    return resolve_python_dag_bindings(request.ti, request.ti_context, task)


def dump_entries(ti_context: TIRunContext) -> list[dict[str, Any]]:
    """Get the stored bindings of *ti_context* as plain dicts, with a key for each field that was stored."""
    return [binding.model_dump(mode="json", exclude_unset=True) for binding in ti_context.arg_bindings or ()]


def resolve_python_dag_bindings(
    ti: TaskInstance, ti_context: TIRunContext, task: Any
) -> list[dict[str, Any]]:
    """
    Resolve the bindings in *ti_context* at this map index, from *task*, the Python Dag's stub task.

    ``map()`` callables run here, as they do in a Python task.

    :raises AirflowSkipException: if a ``map()`` callable skips this instance.
    :raises BindingsMismatchError: if the stored bindings are not for the parameters of the stub.
    :raises ArgResolutionError: if an argument has no value at this map index.
    """
    entries = dump_entries(ti_context)
    check_bindings_match(
        [entry["name"] for entry in entries if entry["kind"] != "kwargs"],
        list(inspect.signature(task.python_callable).parameters),
    )
    return resolve_entries(task, entries, build_resolution_context(ti, ti_context, task))


def check_bindings_match(stored: Sequence[Any], declared: Sequence[Any]) -> None:
    """
    Check that what the Dag stored for a task is what the worker's Dag declares.

    :raises BindingsMismatchError: if they differ.
    """
    if list(stored) != list(declared):
        raise BindingsMismatchError(
            f"The task's stored arguments {list(stored)} do not match the {list(declared)} its Dag declares"
        )


def build_runtime_ti(ti: TaskInstance, ti_context: TIRunContext, task: Any) -> RuntimeTaskInstance:
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

    return RuntimeTaskInstance.model_construct(
        **ti.model_dump(exclude_unset=True),
        task=task,
        bundle_instance=None,
        _ti_context_from_server=ti_context,
        max_tries=ti_context.max_tries,
        start_date=ti_context.start_date or ti_context.dag_run.start_date,
    )


def build_resolution_context(ti: TaskInstance, ti_context: TIRunContext, task: Any) -> Context:
    """
    Build the context ``resolve`` reads, with no template context.

    The server already counted this instance's expansion, so the context carries it instead of having
    ``PlainXComArg.resolve`` ask for it.
    """
    runtime_ti = build_runtime_ti(ti, ti_context, task)
    runtime_ti._cached_template_context = {"expanded_ti_count": ti_context.expanded_ti_count}  # type: ignore[typeddict-item]
    return cast("Context", {"ti": runtime_ti, "task": task, "dag": task.dag})


def bind_call_arguments(task: Any, context: Context) -> tuple[inspect.BoundArguments, set[str]]:
    """
    Resolve the arguments *task* is called with at this map index, and bind them to its signature.

    Returns the bound arguments with the signature's defaults filled in, and the names the call gave.
    A key that is no parameter fails the bind, and a mapped task's expand input fails with the
    errors Python raises, in the order Python raises them.

    The call is checked against *task*'s callable, so only a stub's own defaults count.
    """
    if task.is_mapped:
        mapped, _ = task._expand_mapped_kwargs(context)
        unmapped = task._get_unmap_kwargs(mapped, strict=task._disallow_kwargs_override)
        op_args, op_kwargs = unmapped["op_args"], unmapped["op_kwargs"]
    else:
        op_args, op_kwargs = task.op_args, task.op_kwargs
    args = [resolve_value(value, context) for value in op_args]
    kwargs = {name: resolve_value(value, context) for name, value in op_kwargs.items()}
    bound = inspect.signature(task.python_callable).bind_partial(*args, **kwargs)
    given = set(bound.arguments)
    bound.apply_defaults()
    return bound, given


def resolve_value(value: Any, context: Context) -> Any:
    return value.resolve(context) if isinstance(value, ResolveMixin) else value


def resolve_entries(
    task: Any,
    entries: Sequence[Mapping[str, Any]],
    context: Context,
    *,
    apply_map_names: Collection[str] = (),
    overrides: Mapping[int, dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """
    Bind each stored entry to what *task* resolves it to at this map index.

    :param apply_map_names: The parameters whose value is the element under a ``map()`` that the runtime
        applies, which each get ``apply_map``.
    :param overrides: Bindings built elsewhere, by index of the entry they replace.
    :raises ArgResolutionError: if an argument has no value at this map index.
    """
    bound, given = bind_call_arguments(task, context)
    bindings = []
    for index, entry in enumerate(entries):
        if overrides and index in overrides:
            bindings.append(overrides[index])
        elif entry["kind"] == "literal":
            bindings.append(dict(entry))
        else:
            binding = build_argument_binding(entry, bound, given)
            if entry["name"] in apply_map_names and binding["kind"] == "literal":
                binding["apply_map"] = True
            bindings.append(binding)
    return bindings


def build_argument_binding(
    entry: Mapping[str, Any], bound: inspect.BoundArguments, given: Collection[str]
) -> dict[str, Any]:
    """Get the binding for *entry* from the argument it was bound to."""
    name = entry["name"]
    if name not in bound.arguments:
        raise ArgResolutionError(f"Argument {name!r} has no value at this map index")
    return build_value_binding(entry, bound.arguments[name], from_default=name not in given)


def build_value_binding(
    entry: Mapping[str, Any], value: Any, *, from_default: bool = False
) -> dict[str, Any]:
    """Get the ``sequence`` binding for a mapped producer's whole output, else the ``literal`` of *value*."""
    if isinstance(value, LazyXComSequence):
        binding: dict[str, Any] = {
            "name": entry["name"],
            "kind": "sequence",
            "task_id": value._xcom_arg.operator.task_id,
        }
        if (value_schema := entry.get("value_schema")) is not None:
            binding["value_schema"] = value_schema
        return binding
    return build_literal(entry, value, from_default=from_default)


def build_literal(entry: Mapping[str, Any], value: Any, *, from_default: bool = False) -> dict[str, Any]:
    """
    Get the ``literal`` binding of *value* for *entry*.

    :raises ArgResolutionError: if *value* is not JSON-serializable.
    """
    json_value = to_json(value)
    try:
        json.dumps(json_value, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise ArgResolutionError(f"Argument {entry['name']!r} is not JSON-serializable: {e}") from e
    binding: dict[str, Any] = {"name": entry["name"], "kind": "literal", "value": json_value}
    if (value_schema := entry.get("value_schema")) is not None:
        binding["value_schema"] = value_schema
    if from_default:
        binding["from_default"] = True
    return binding


def to_json(value: Any) -> Any:
    """Turn what Python resolution gives, such as a ``zip()`` tuple, into the JSON the runtime receives."""
    if isinstance(value, Mapping):
        return {str(key): to_json(item) for key, item in value.items()}
    if isinstance(value, (str, bytes)):
        return value
    if isinstance(value, Sequence):
        return [to_json(item) for item in value]
    return value
