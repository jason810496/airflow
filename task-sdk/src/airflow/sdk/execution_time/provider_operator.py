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
Build the Python operator that a task of a Lang SDK Dag runs.

A Dag written with a Lang SDK has no file that Python can import. For a task that a Python provider
operator runs, the SDK writes the operator's class path and constructor arguments into the serialized
Dag, and the Execution API sends them to the worker with the Dag's edges in
``TIRunContext.provider_operator``. :func:`build_provider_operator` turns that into the operator, and
the task then runs as any Python operator does.

The other tasks of the Dag become placeholders that keep their task IDs and edges, which is all an
operator reads of its Dag: the tasks it skips, and the upstream tasks whose results its arguments take.

Limits:

* The placeholder Dag has no task groups, params or Dag callbacks. An operator that names a task group,
  such as a branch to a group, does not resolve it.
* Only the operator's own arguments travel, plus its ``execution_timeout``. Options that the worker
  applies from the operator object, such as outlets, inlets, callbacks and ``do_xcom_push``, are not set.
* A task whose operator is implemented in a Lang SDK runtime cannot be built here.
"""

from __future__ import annotations

import datetime
from typing import TYPE_CHECKING, Any

from airflow.sdk._shared.module_loading import import_string
from airflow.sdk.api.datamodels._generated import LiteralArgBinding, XComArgBinding
from airflow.sdk.bases.operator import BaseOperator
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.definitions.dag import DAG
from airflow.sdk.definitions.xcom_arg import XComArg

if TYPE_CHECKING:
    from collections.abc import Callable, Collection

    from airflow.sdk.api.datamodels._generated import TaskArgBinding, TIProviderOperator


class ProviderOperatorError(ValueError):
    """The provider operator of a task cannot be built."""


class _PlaceholderTask(BaseOperator):
    """Stands in for a task of the Dag that this worker does not run."""

    def execute(self, context):
        raise RuntimeError(f"Task {self.task_id!r} is a placeholder and does not run here")


def _parse_date_time(value: Any) -> datetime.datetime:
    moment = datetime.datetime.fromisoformat(value)
    return moment if moment.tzinfo else moment.replace(tzinfo=datetime.UTC)


_LITERAL_CONVERTERS: dict[str, Callable[[Any], Any]] = {
    "date-time": _parse_date_time,
    "duration-seconds": lambda seconds: datetime.timedelta(seconds=seconds),
}
"""The ``format`` of a ``value_schema`` that a Lang SDK sets for a value that JSON has no type for."""


def _convert_literal(binding: LiteralArgBinding) -> Any:
    value = binding.value
    value_format = binding.value_schema.root.get("format") if binding.value_schema else None
    if value is None or value_format not in _LITERAL_CONVERTERS:
        return value
    try:
        return _LITERAL_CONVERTERS[value_format](value)
    except (TypeError, ValueError) as exc:
        raise ProviderOperatorError(
            f"Argument {binding.name!r} is not a valid {value_format}: {value!r}"
        ) from exc


def resolve_binding(binding: TaskArgBinding, dag: DAG, template_fields: Collection[str]) -> tuple[str, Any]:
    """
    Resolve one constructor argument as the Dag declares it, and return its name and value.

    A literal is its value, as the Python type its ``value_schema`` names. The result of another task
    becomes the :class:`~airflow.sdk.XComArg` of that task in *dag*, and only a template field can take it.

    :raises ProviderOperatorError: when the argument cannot be resolved.
    """
    match binding.root:
        case LiteralArgBinding(name=name) as literal:
            return name, _convert_literal(literal)
        case XComArgBinding(name=name, task_id=task_id):
            if name not in template_fields:
                raise ProviderOperatorError(
                    f"Argument {name!r} takes the result of task {task_id!r}, "
                    "but only a template field can take a task result"
                )
            if (upstream := dag.task_dict.get(task_id)) is None:
                raise ProviderOperatorError(f"Argument {name!r} takes the result of unknown task {task_id!r}")
            return name, XComArg(upstream, key=BaseXCom.XCOM_RETURN_KEY)
        case other:
            name = getattr(other, "name", "**")
            raise ProviderOperatorError(
                f"Argument {name!r} is a {other.kind!r} binding, which a provider operator does not take"
            )


def _find_operator_class(classpath: str) -> type[BaseOperator]:
    try:
        operator_class = import_string(classpath)
    except ImportError as exc:
        raise ProviderOperatorError(
            f"Cannot import operator {classpath}; is the provider that has it installed on this worker?"
        ) from exc
    except Exception as exc:
        raise ProviderOperatorError(
            f"Cannot import operator {classpath}: {type(exc).__name__}: {exc}"
        ) from exc
    # The serialized Dag names a class, so only an operator class is built, never arbitrary code.
    if not isinstance(operator_class, type) or not issubclass(operator_class, BaseOperator):
        raise ProviderOperatorError(f"{classpath} is not an operator class")
    if operator_class.is_stub:
        raise ProviderOperatorError(
            f"{classpath} is implemented in a Lang SDK runtime and cannot run in Python; "
            "route the queue of its task to the coordinator of that runtime"
        )
    return operator_class


def build_provider_operator(
    operator: TIProviderOperator,
    *,
    dag_id: str,
    task_id: str,
    fileloc: str,
    execution_timeout: float | None = None,
) -> BaseOperator:
    """
    Build task *task_id* from the provider *operator*, in a Dag that holds its edges.

    :param fileloc: The Dag file, which the operator reads to find files that its templates name.
    :param execution_timeout: The task's timeout in seconds, from the run context. Zero means no timeout.
    :raises ProviderOperatorError: when the operator cannot be built.
    """
    operator_class = _find_operator_class(operator.classpath)
    task_ids = {
        *operator.downstream_task_ids,
        *(downstream for ids in operator.downstream_task_ids.values() for downstream in ids),
    }

    dag = DAG(dag_id, schedule=None)
    dag.fileloc = fileloc
    try:
        with dag:
            # Placeholders come first, so that an argument can take the result of any of them.
            for other_id in sorted(task_ids - {task_id}):
                _PlaceholderTask(task_id=other_id)
            kwargs = dict(
                resolve_binding(binding, dag, operator_class.template_fields) for binding in operator.kwargs
            )
            task = operator_class(task_id=task_id, **kwargs)
    except ProviderOperatorError:
        raise
    except Exception as exc:
        raise ProviderOperatorError(
            f"Cannot build operator {operator.classpath} from its arguments: {type(exc).__name__}: {exc}"
        ) from exc

    for upstream_id, downstream_ids in operator.downstream_task_ids.items():
        for downstream_id in downstream_ids:
            dag.task_dict[upstream_id].set_downstream(dag.task_dict[downstream_id])
    if execution_timeout is not None:
        task.execution_timeout = datetime.timedelta(seconds=execution_timeout)
    return task
