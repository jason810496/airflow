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
Materialize the constructor arguments of a Lang SDK provider operator, at Dag-serialization time.

A ``LangSdkProviderOperator`` of a Python Dag only describes an operator that a Lang SDK implements. Its
arguments are written to ``_operator_kwargs`` as the argument bindings that a Lang SDK Dag writes for the same
operator, so the runtime reads one shape. An argument that is left at its default is not written, because the
Lang SDK applies its own default.
"""

from __future__ import annotations

import datetime
import math
from collections.abc import Mapping
from inspect import Parameter, signature
from typing import TYPE_CHECKING, Any

from airflow.models.xcom import XCOM_RETURN_KEY
from airflow.sdk import LangSdkProviderOperator, XComArg
from airflow.sdk.definitions.xcom_arg import PlainXComArg
from airflow.serialization.stub_arg_bindings import (
    ArgBindingEntry,
    LiteralBindingEntry,
    XComBindingEntry,
    _build_xcom_binding,
)

if TYPE_CHECKING:
    from airflow.sdk.definitions._internal.abstractoperator import AbstractOperator

_DATE_TIME = {"type": "string", "format": "date-time"}
_DURATION_SECONDS = {"type": "number", "format": "duration-seconds"}


def _contains_xcom_arg(value: Any) -> bool:
    if isinstance(value, XComArg):
        return True
    if isinstance(value, Mapping):
        return any(_contains_xcom_arg(item) for item in value.values())
    if isinstance(value, (list, tuple, set, frozenset)):
        return any(_contains_xcom_arg(item) for item in value)
    return False


def _to_json(value: Any, label: str) -> Any:
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{label} is {value}, which JSON cannot carry")
        return value
    if isinstance(value, Mapping):
        if not all(isinstance(key, str) for key in value):
            raise ValueError(f"{label} has a key that is not a string")
        return {key: _to_json(item, label) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_to_json(item, label) for item in value]
    if isinstance(value, (set, frozenset)):
        # A set has no order, and the serialized Dag must not change between two parses.
        return sorted((_to_json(item, label) for item in value), key=repr)
    raise ValueError(f"{label} holds a value of type {type(value).__name__}, which JSON cannot carry")


def _build_literal(name: str, value: Any, label: str) -> LiteralBindingEntry:
    # A datetime or a timedelta is only converted as a whole argument, never inside a collection.
    if isinstance(value, datetime.datetime):
        return {"name": name, "kind": "literal", "value": value.isoformat(), "value_schema": dict(_DATE_TIME)}
    if isinstance(value, datetime.timedelta):
        return {
            "name": name,
            "kind": "literal",
            "value": value.total_seconds(),
            "value_schema": dict(_DURATION_SECONDS),
        }
    return {"name": name, "kind": "literal", "value": _to_json(value, label)}


def _build_xcom(op: LangSdkProviderOperator, name: str, value: Any, label: str) -> XComBindingEntry:
    if not isinstance(value, PlainXComArg):
        raise ValueError(f"{label} must be the whole result of one task, not part of a value")
    producer = value.operator
    if name not in op.template_fields:
        raise ValueError(
            f"{label} takes the result of task {producer.task_id!r}, but only a template field can take a task result"
        )
    if value.key != XCOM_RETURN_KEY:
        raise ValueError(f"{label} takes XCom key {value.key!r}, but only the return value can be passed")
    entry = _build_xcom_binding(value, name, op)
    if entry["kind"] != "xcom":
        raise ValueError(f"{label} takes the result of {producer.task_id!r}, which runs more than once")
    return entry


def _is_default(value: Any, parameter: Parameter | None) -> bool:
    if parameter is None or parameter.default is Parameter.empty:
        return False
    # An int is not the bool default, nor a float the int one.
    return type(value) is type(parameter.default) and value == parameter.default


def build_operator_kwargs(op: AbstractOperator) -> list[ArgBindingEntry] | None:
    """
    Bind the arguments of a ``LangSdkProviderOperator`` to its constructor, in the order of ``operator_params``.

    Returns ``None`` for any other operator.

    A result of another task becomes an ``xcom`` binding. It must be the whole value of a template field, and
    the task must run once. A datetime and a timedelta are ``literal`` bindings with a ``value_schema`` of
    ``date-time`` or ``duration-seconds``. Any other value must be JSON, and a set or a tuple becomes a list.

    :raises ValueError: when an argument cannot be bound, naming the argument.
    """
    if not isinstance(op, LangSdkProviderOperator):
        return None
    parameters = signature(type(op).__init__).parameters
    entries: list[ArgBindingEntry] = []
    for name in op.operator_params:
        value = getattr(op, name)
        label = f"Argument {name!r} of task {op.task_id!r}"
        if _contains_xcom_arg(value):
            entries.append(_build_xcom(op, name, value, label))
        elif not _is_default(value, parameters.get(name)):
            entries.append(_build_literal(name, value, label))
    return entries
