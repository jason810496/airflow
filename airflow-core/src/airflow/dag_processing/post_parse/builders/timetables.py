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
Build the timetable of a Dag from the ``schedule`` a language SDK writes.

The ``timetable`` of the Dag data is one of:

- a string, which is a cron expression or a preset such as ``@daily``, ``@once`` or ``@continuous``;
- null, which is no schedule;
- ``{"__type": <import path>, "__kwargs": {...}}``, a built-in timetable class with the keyword arguments of its
  Python constructor, where a duration is a number of seconds and a datetime is an ISO 8601 string with an offset;
- the stored form ``{"__type", "__var"}``, which this module does not build.

A string or null becomes the timetable a Python Dag gets from the same ``schedule``. The built-in timetables that
take assets and the timetables of plugins are not supported yet.
"""

from __future__ import annotations

import datetime
import math
from typing import TYPE_CHECKING, Any

import attrs
import pendulum

from airflow.dag_processing.post_parse.builders.envelope import (
    Arguments,
    Check,
    check_integer,
    check_string,
    check_timezone,
    construct,
    open_envelope,
)
from airflow.sdk import (
    CronDataIntervalTimetable,
    CronTriggerTimetable,
    DeltaDataIntervalTimetable,
    DeltaTriggerTimetable,
    EventsTimetable,
    MultipleCronTriggerTimetable,
)
from airflow.sdk.definitions.dag import _create_timetable
from airflow.sdk.definitions.timetables.assets import PartitionedAtRuntime
from airflow.sdk.definitions.timetables.simple import ContinuousTimetable, NullTimetable, OnceTimetable
from airflow.sdk.definitions.timetables.trigger import CronPartitionTimetable
from airflow.serialization.encoders import _Serializer

if TYPE_CHECKING:
    from airflow.sdk.bases.timetable import BaseTimetable

_VAR = "__var"


def is_stored_form(schedule: Any) -> bool:
    """Whether *schedule* is the stored ``{"__type", "__var"}`` form, which an SDK wrote before the others."""
    return isinstance(schedule, dict) and _VAR in schedule


def _boolean(value: Any) -> bool:
    if not isinstance(value, bool):
        raise ValueError("must be true or false")
    return value


def _duration(value: Any) -> datetime.timedelta:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError("must be a number of seconds")
    try:
        return datetime.timedelta(seconds=value)
    except OverflowError:
        raise ValueError("is too large") from None


def _run_immediately(value: Any) -> bool | datetime.timedelta:
    if isinstance(value, bool):
        return value
    try:
        return _duration(value)
    except ValueError:
        raise ValueError("must be true, false or a number of seconds") from None


def _crons(value: Any) -> list[str]:
    if not isinstance(value, list) or not value or not all(isinstance(item, str) for item in value):
        raise ValueError("must be a list of at least one cron expression")
    return value


def _event_dates(value: Any) -> list[pendulum.DateTime]:
    if not isinstance(value, list):
        raise ValueError("must be a list of ISO 8601 strings with an offset")
    dates = []
    for item in value:
        try:
            parsed = datetime.datetime.fromisoformat(item)
        except (TypeError, ValueError):
            parsed = None
        if parsed is None or parsed.tzinfo is None:
            raise ValueError(f"must hold ISO 8601 strings with an offset, got {item!r}")
        dates.append(pendulum.instance(parsed))
    return dates


@attrs.frozen
class _Param:
    name: str
    check: Check
    required: bool = False
    varargs: bool = False


_TIMEZONE = _Param("timezone", check_timezone, required=True)
_INTERVAL = _Param("interval", _duration)
_RUN_IMMEDIATELY = _Param("run_immediately", _run_immediately)

_LEAVES: dict[type[BaseTimetable], tuple[_Param, ...]] = {
    CronDataIntervalTimetable: (_Param("expression", check_string, required=True), _TIMEZONE),
    CronTriggerTimetable: (
        _Param("expression", check_string, required=True),
        _TIMEZONE,
        _INTERVAL,
        _RUN_IMMEDIATELY,
    ),
    CronPartitionTimetable: (
        _Param("cron", check_string, required=True),
        _TIMEZONE,
        _Param("run_offset", check_integer),
        _RUN_IMMEDIATELY,
        _Param("key_format", check_string),
    ),
    MultipleCronTriggerTimetable: (
        _Param("crons", _crons, required=True, varargs=True),
        _TIMEZONE,
        _INTERVAL,
        _RUN_IMMEDIATELY,
    ),
    DeltaDataIntervalTimetable: (_Param("delta", _duration, required=True),),
    DeltaTriggerTimetable: (_Param("delta", _duration, required=True), _INTERVAL),
    EventsTimetable: (
        _Param("event_dates", _event_dates, required=True),
        _Param("restrict_to_events", _boolean),
        _Param("description", check_string),
    ),
    OnceTimetable: (),
    ContinuousTimetable: (),
    NullTimetable: (),
    PartitionedAtRuntime: (),
}
_LEAF_PATHS = {_Serializer.BUILTIN_TIMETABLES[cls]: (cls, params) for cls, params in _LEAVES.items()}


def build_timetable(schedule: Any, *, dag_timezone: Any) -> BaseTimetable:
    """
    Construct the timetable that *schedule* describes, as a Python Dag gets it.

    :param dag_timezone: the timezone of the Dag, for a cron expression that carries none.
    :raises ValueError: when *schedule* is not the shape an SDK writes, or a constructor refuses its arguments.
    """
    if schedule is None or isinstance(schedule, str):
        return _create_timetable(schedule, dag_timezone)
    path, args = open_envelope(schedule, "/timetable", "timetable")
    try:
        cls, params = _LEAF_PATHS[path]
    except KeyError:
        raise args.error(f"{path!r} is not a built-in timetable that a language SDK can send") from None
    return _build_leaf(cls, params, args)


def _build_leaf(cls: type[BaseTimetable], params: tuple[_Param, ...], args: Arguments) -> BaseTimetable:
    positional: list[Any] = []
    kwargs: dict[str, Any] = {}
    for param in params:
        taken = args.take(param.name, param.check, required=param.required)
        if param.varargs:
            positional.extend(taken.get(param.name, ()))
        else:
            kwargs.update(taken)
    return construct(cls, args, positional, kwargs)
