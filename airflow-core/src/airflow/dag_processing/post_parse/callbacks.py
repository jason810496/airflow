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
Read the callbacks and deadline alerts that a language SDK writes in a Dag, and check them.

An SDK keeps the Python references of its callbacks in ``callback_defs`` of the Dag and of each task, and its
deadline alerts in ``deadline``. A reference is ``{"kind": "python_sync", "path", "kwargs", "executor",
"queue"}``. An alert is a name, a reference, an interval in seconds and a callback, which is an SDK function
(``"sdk_function"``) or a Python reference (``"python_sync"`` or ``"python_async"``).

The readers build what core can build, and leave the Python references to the Python sidecar, so no Dag author's
code runs in the Dag processor. They refuse a value that a Python Dag could not hold, naming where it sits.
A location is a JSON pointer from the ``dag`` object, such as ``/tasks/2/__var/callback_defs``.
"""

from __future__ import annotations

import datetime
import math
from collections.abc import Collection, Iterator
from typing import Any

import attrs

from airflow.sdk.definitions.callback import DeadlineAlertCallback  # noqa: SDK001
from airflow.serialization.definitions.deadline import SerializedReferenceModels

_VAR = "__var"
_DAG_CALLBACK_TYPES = ("on_success_callback", "on_failure_callback")
_TASK_CALLBACK_TYPES = (
    "on_execute_callback",
    "on_success_callback",
    "on_failure_callback",
    "on_retry_callback",
    "on_skipped_callback",
)
_REFERENCE_KINDS = (
    "dag_run_logical_date",
    "dag_run_queued_at",
    "fixed_datetime",
    "average_runtime",
    "python",
)


@attrs.frozen
class PythonCallback:
    """A Python reference that the Python sidecar constructs, as a ``SyncCallback`` or an ``AsyncCallback``."""

    location: str
    is_async: bool
    path: str
    kwargs: dict[str, Any]
    executor: str | None
    queue: str | None


@attrs.frozen
class PythonReference:
    """A custom deadline reference that the Python sidecar constructs from a class a plugin registers."""

    location: str
    path: str
    kwargs: dict[str, Any]


@attrs.frozen
class DeclaredCallbacks:
    """The Python references of one Dag or task, by callback type, in the order they run."""

    owner: dict[str, Any]
    """The Dag or task fields, or the partial arguments of a mapped task, whose ``callback_defs`` hold them."""
    callbacks: dict[str, list[PythonCallback]]


@attrs.frozen
class DeclaredAlert:
    """A deadline alert in the raw data of a Dag, with the parts that core builds already built."""

    location: str
    name: str | None
    interval: datetime.timedelta
    reference: SerializedReferenceModels.SerializedBaseDeadlineReference | PythonReference
    callback: DeadlineAlertCallback | PythonCallback


def iter_declared_callbacks(dag: dict[str, Any]) -> Iterator[DeclaredCallbacks]:
    """
    Yield the Python references of the Dag and of each task that has any.

    A mapped task keeps its ``callback_defs`` and its ``has_on_*_callback`` flags in its partial arguments. A
    list of references needs its flag, which says that the Dag or task has a callback of that type.

    :raises ValueError: when ``callback_defs`` is not the form an SDK writes, naming where it sits.
    """
    yield from _read_callbacks(dag, "", f"Dag {dag['dag_id']!r}", _DAG_CALLBACK_TYPES)
    for position, encoded in enumerate(dag.get("tasks") or ()):
        task = encoded[_VAR]
        mapped = bool(task.get("_is_mapped"))
        fields = (task.get("partial_kwargs") or {}) if mapped else task
        base = f"/tasks/{position}/{_VAR}" + ("/partial_kwargs" if mapped else "")
        yield from _read_callbacks(fields, base, f"task {task['task_id']!r}", _TASK_CALLBACK_TYPES)


def _read_callbacks(
    fields: dict[str, Any], base: str, owner: str, types: Collection[str]
) -> Iterator[DeclaredCallbacks]:
    if (defs := fields.get("callback_defs")) is None:
        return
    location = f"{base}/callback_defs"
    if not isinstance(defs, dict):
        raise _invalid("callback_defs", location, "must be a map of callback types to lists")
    callbacks: dict[str, list[PythonCallback]] = {}
    for callback_type, entries in defs.items():
        if callback_type not in types:
            raise _invalid("callback_defs", location, f"{callback_type!r} is not a callback of {owner}")
        if not isinstance(entries, list):
            raise _invalid("callback_defs", f"{location}/{callback_type}", "must be a list")
        if entries and fields.get(f"has_{callback_type}") is not True:
            raise _invalid(
                "callback_defs",
                f"{location}/{callback_type}",
                f"{owner} has references, so has_{callback_type} must be true",
            )
        callbacks[callback_type] = [
            _read_reference_callback(entry, f"{location}/{callback_type}/{index}", callback_type)
            for index, entry in enumerate(entries)
        ]
    yield DeclaredCallbacks(owner=fields, callbacks=callbacks)


def _read_reference_callback(entry: Any, location: str, callback_type: str) -> PythonCallback:
    if isinstance(entry, dict) and entry.get("kind") == "python_async":
        raise _invalid("callback", location, "an async callback is only for a deadline alert")
    callback = _read_python_callback(entry, location, is_async=False)
    if callback_type == "on_execute_callback" and (callback.executor or callback.queue):
        raise _invalid(
            "callback", location, "on_execute_callback runs in the task, so it takes no queue or executor"
        )
    return callback


def _read_python_callback(entry: Any, location: str, *, is_async: bool) -> PythonCallback:
    kind = "python_async" if is_async else "python_sync"
    if not isinstance(entry, dict) or entry.get("kind") != kind:
        raise _invalid("callback", location, f'must be a map with the kind "{kind}"')
    _refuse_unknown(entry, {"kind", "path", "kwargs", "executor", "queue"}, "callback", location)
    executor = _read_optional_string(entry, "executor", "callback", location)
    if is_async and executor is not None:
        raise _invalid(
            "callback", location, "an async callback runs in the triggerer, so it takes no executor"
        )
    return PythonCallback(
        location=location,
        is_async=is_async,
        path=_read_path(entry, "callback", location),
        kwargs=_read_kwargs(entry, "callback", location),
        executor=executor,
        queue=_read_optional_string(entry, "queue", "callback", location),
    )


def read_deadline_alerts(dag: dict[str, Any]) -> list[DeclaredAlert]:
    """
    Return the deadline alerts of the Dag, or none when it has no ``deadline``.

    :raises ValueError: when ``deadline`` is not a list of alerts in the form an SDK writes, naming where one sits.
    """
    if (alerts := dag.get("deadline")) is None:
        return []
    if not isinstance(alerts, list):
        raise _invalid("deadline", "/deadline", "must be a list of deadline alerts")
    return [_read_alert(alert, f"/deadline/{index}") for index, alert in enumerate(alerts)]


def _read_alert(alert: Any, location: str) -> DeclaredAlert:
    if not isinstance(alert, dict):
        raise _invalid("deadline alert", location, "must be a map")
    _refuse_unknown(alert, {"name", "reference", "interval", "callback"}, "deadline alert", location)
    return DeclaredAlert(
        location=location,
        name=_read_optional_string(alert, "name", "deadline alert", location),
        interval=_read_interval(alert.get("interval"), f"{location}/interval"),
        reference=_read_reference(alert.get("reference"), f"{location}/reference"),
        callback=_read_alert_callback(alert.get("callback"), f"{location}/callback"),
    )


def _read_interval(value: Any, location: str) -> datetime.timedelta:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0
    ):
        raise _invalid("deadline interval", location, "must be a number of seconds that is not negative")
    try:
        return datetime.timedelta(seconds=value)
    except OverflowError:
        raise _invalid("deadline interval", location, "is too large") from None


def _read_reference(
    raw: Any, location: str
) -> SerializedReferenceModels.SerializedBaseDeadlineReference | PythonReference:
    kind = raw.get("kind") if isinstance(raw, dict) else None
    if kind not in _REFERENCE_KINDS:
        raise _invalid(
            "deadline reference", location, f"must be a map with a kind of {', '.join(_REFERENCE_KINDS)}"
        )
    models = SerializedReferenceModels
    match kind:
        case "dag_run_logical_date" | "dag_run_queued_at":
            _refuse_unknown(raw, {"kind"}, "deadline reference", location)
            return (
                models.DagRunLogicalDateDeadline()
                if kind == "dag_run_logical_date"
                else models.DagRunQueuedAtDeadline()
            )
        case "fixed_datetime":
            _refuse_unknown(raw, {"kind", "at"}, "deadline reference", location)
            return models.FixedDatetimeDeadline(_datetime=_read_datetime(raw.get("at"), location))
        case "average_runtime":
            _refuse_unknown(raw, {"kind", "max_runs", "min_runs"}, "deadline reference", location)
            max_runs = _read_runs(raw, "max_runs", models.AverageRuntimeDeadline.DEFAULT_LIMIT, location)
            return models.AverageRuntimeDeadline(
                max_runs=max_runs, min_runs=_read_runs(raw, "min_runs", max_runs, location)
            )
        case _:
            _refuse_unknown(raw, {"kind", "path", "kwargs"}, "deadline reference", location)
            return PythonReference(
                location=location,
                path=_read_path(raw, "deadline reference", location),
                kwargs=_read_kwargs(raw, "deadline reference", location),
            )


def _read_datetime(value: Any, location: str) -> datetime.datetime:
    try:
        parsed = datetime.datetime.fromisoformat(value)
    except (TypeError, ValueError):
        parsed = None
    if parsed is None or parsed.tzinfo is None:
        raise _invalid(
            "deadline reference", location, f"at must be an ISO 8601 string with an offset, got {value!r}"
        )
    return parsed


def _read_runs(raw: dict[str, Any], name: str, default: int, location: str) -> int:
    if (value := raw.get(name)) is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise _invalid("deadline reference", location, f"{name} must be a positive integer")
    return value


def _read_alert_callback(raw: Any, location: str) -> DeadlineAlertCallback | PythonCallback:
    match raw.get("kind") if isinstance(raw, dict) else None:
        case "sdk_function":
            _refuse_unknown(raw, {"kind", "path", "queue", "executor"}, "callback", location)
            queue = _read_optional_string(raw, "queue", "callback", location)
            executor = _read_optional_string(raw, "executor", "callback", location)
            if executor is not None and queue is None:
                raise _invalid(
                    "callback",
                    location,
                    "an SDK function with an executor needs a queue, since the default queue may have no coordinator",
                )
            return DeadlineAlertCallback(
                _read_path(raw, "callback", location), queue=queue, executor=executor
            )
        case "python_sync":
            return _read_python_callback(raw, location, is_async=False)
        case "python_async":
            return _read_python_callback(raw, location, is_async=True)
        case _:
            raise _invalid(
                "callback", location, "must be a map with a kind of sdk_function, python_sync or python_async"
            )


def _read_path(fields: dict[str, Any], what: str, location: str) -> str:
    path = fields.get("path")
    if not isinstance(path, str) or not path.strip():
        raise _invalid(what, location, "path must be a non-empty string")
    return path


def _read_kwargs(fields: dict[str, Any], what: str, location: str) -> dict[str, Any]:
    kwargs = fields.get("kwargs", {})
    if not isinstance(kwargs, dict):
        raise _invalid(what, location, "kwargs must be a map")
    return kwargs


def _read_optional_string(fields: dict[str, Any], name: str, what: str, location: str) -> str | None:
    if (value := fields.get(name)) is not None and not isinstance(value, str):
        raise _invalid(what, location, f"{name} must be a string")
    return value


def _refuse_unknown(fields: dict[str, Any], known: Collection[str], what: str, location: str) -> None:
    if unknown := sorted(set(fields) - set(known)):
        raise _invalid(what, location, f"unexpected field {', '.join(repr(name) for name in unknown)}")


def _invalid(what: str, location: str, message: str) -> ValueError:
    return ValueError(f"Invalid {what} at {location}: {message}")
