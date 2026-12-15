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
- ``{"__type": <import path>, "__kwargs": {...}}``, a timetable class with the keyword arguments of its Python
  constructor, where a duration is a number of seconds and a datetime is an ISO 8601 string with an offset;
- the stored form ``{"__type", "__var"}``, which this module does not build.

A string or null becomes the timetable a Python Dag gets from the same ``schedule``. A built-in timetable is
constructed here, as core code. A timetable that a plugin registers is constructed by the parse-time Python
sidecar, and the caller passes its decoded result in through ``plugin_at``. No Dag author's code runs in the
Dag processor.

The timetables that take assets are constructed as the classes of core, around the asset condition in the stored
form, so an asset watcher keeps the trigger that an earlier step built for it. They pick up Python's default
for ``batch_asset_events`` when the SDK leaves it out.
"""

from __future__ import annotations

import datetime
import math
from collections.abc import Callable, Iterator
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
from airflow.dag_processing.post_parse.builders.mappers import DEFAULT_MAPPER, MAPPER_CONFIG
from airflow.partition_mappers.base import PartitionMapper as CorePartitionMapper
from airflow.sdk import (
    AssetAndTimeSchedule,
    AssetOrTimeSchedule,
    CronDataIntervalTimetable,
    CronTriggerTimetable,
    DeltaDataIntervalTimetable,
    DeltaTriggerTimetable,
    EventsTimetable,
    MultipleCronTriggerTimetable,
    PartitionedAssetTimetable,
)
from airflow.sdk.definitions.dag import _create_timetable
from airflow.sdk.definitions.timetables.assets import AssetTriggeredTimetable, PartitionedAtRuntime
from airflow.sdk.definitions.timetables.simple import ContinuousTimetable, NullTimetable, OnceTimetable
from airflow.sdk.definitions.timetables.trigger import CronPartitionTimetable
from airflow.serialization.decoders import decode_asset_like, decode_partition_mapper
from airflow.serialization.encoders import _Serializer, coerce_to_core_timetable, encode_partition_mapper
from airflow.timetables import assets as core_assets, simple as core_simple
from airflow.timetables.base import Timetable as CoreTimetable

if TYPE_CHECKING:
    from airflow.sdk.bases.timetable import BaseTimetable
    from airflow.serialization.definitions.assets import SerializedAssetBase

_VAR = "__var"

PluginTimetableResolver = Callable[[str], CoreTimetable]
"""Return the timetable that the plugin timetable at a location decoded to."""
PartitionMapperResolver = Callable[[str], Any]
"""Return the partition mapper that an earlier step built at a location."""


@attrs.frozen
class PluginTimetableRef:
    """A timetable that a plugin registers, which only the Python sidecar constructs."""

    location: str
    import_path: str
    kwargs: dict[str, Any]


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


def _asset_condition(value: Any) -> SerializedAssetBase:
    if not isinstance(value, dict):
        raise ValueError("must be an asset, an alias, a reference or a condition of them")
    try:
        return decode_asset_like(value)
    except (AttributeError, KeyError, TypeError, ValueError) as e:
        raise ValueError(f"is not an asset condition: {e!r}") from None


def _mapper_pairs(value: Any) -> list[tuple[Any, Any]]:
    if not isinstance(value, list) or not all(
        isinstance(pair, (list, tuple)) and len(pair) == 2 for pair in value
    ):
        raise ValueError("must be a list of [asset, mapper] pairs")
    return [(asset, mapper) for asset, mapper in value]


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
_PATHS = _Serializer.BUILTIN_TIMETABLES
_LEAF_PATHS = {_PATHS[cls]: (cls, params) for cls, params in _LEAVES.items()}

ASSET_TIMETABLES = frozenset(
    _PATHS[cls]
    for cls in (AssetTriggeredTimetable, AssetOrTimeSchedule, AssetAndTimeSchedule, PartitionedAssetTimetable)
)
"""The import paths of the built-in timetables that hold an asset condition in their ``assets`` argument."""
_ASSET_TRIGGERED, _ASSET_OR_TIME, _ASSET_AND_TIME, _PARTITIONED = (
    _PATHS[cls]
    for cls in (AssetTriggeredTimetable, AssetOrTimeSchedule, AssetAndTimeSchedule, PartitionedAssetTimetable)
)
_NESTING = frozenset({_ASSET_OR_TIME, _ASSET_AND_TIME})
_NESTED_TIMETABLE = "timetable"


def iter_plugin_timetables(schedule: Any, location: str = "/timetable") -> Iterator[PluginTimetableRef]:
    """
    Yield each timetable in *schedule*, itself or nested in a built-in one, that is not a built-in.

    A string, null and the stored form have none.

    :raises ValueError: when an envelope on the way is not the shape an SDK writes.
    """
    if schedule is None or isinstance(schedule, str) or is_stored_form(schedule):
        return
    path, args = open_envelope(schedule, location, "timetable")
    if path in _NESTING:
        yield from iter_plugin_timetables(
            args.kwargs.get(_NESTED_TIMETABLE), args.nested_location(_NESTED_TIMETABLE)
        )
    elif path not in _LEAF_PATHS and path not in ASSET_TIMETABLES:
        yield PluginTimetableRef(location=location, import_path=path, kwargs=args.kwargs)


def build_timetable(
    schedule: Any,
    *,
    dag_timezone: Any,
    mapper_at: PartitionMapperResolver,
    plugin_at: PluginTimetableResolver,
) -> BaseTimetable | CoreTimetable:
    """
    Construct the timetable that *schedule* describes, as a Python Dag gets it.

    :param dag_timezone: the timezone of the Dag, for a cron expression that carries none.
    :param mapper_at: returns the partition mapper that an earlier step built at a location.
    :param plugin_at: returns the timetable that the plugin timetable at a location decoded to.
    :raises ValueError: when *schedule* is not the shape an SDK writes, or a constructor refuses its arguments.
    """
    if schedule is None or isinstance(schedule, str):
        return _create_timetable(schedule, dag_timezone)
    return _Builder(mapper_at, plugin_at).timetable(schedule, "/timetable")


def _core_mapper(mapper: Any) -> CorePartitionMapper:
    return (
        mapper
        if isinstance(mapper, CorePartitionMapper)
        else decode_partition_mapper(encode_partition_mapper(mapper))
    )


class _Builder:
    def __init__(self, mapper_at: PartitionMapperResolver, plugin_at: PluginTimetableResolver):
        self._mapper_at = mapper_at
        self._plugin_at = plugin_at

    def timetable(
        self, envelope: Any, location: str, *, nested: bool = False
    ) -> BaseTimetable | CoreTimetable:
        path, args = open_envelope(envelope, location, "timetable")
        if (leaf := _LEAF_PATHS.get(path)) is not None:
            return self._leaf(*leaf, args)
        if path in ASSET_TIMETABLES:
            if nested:
                raise args.error("a timetable that takes assets cannot be nested in another")
            return self._with_assets(path, args)
        return self._plugin_at(location)

    def _leaf(self, cls: type[BaseTimetable], params: tuple[_Param, ...], args: Arguments) -> BaseTimetable:
        positional: list[Any] = []
        kwargs: dict[str, Any] = {}
        for param in params:
            taken = args.take(param.name, param.check, required=param.required)
            if param.varargs:
                positional.extend(taken.get(param.name, ()))
            else:
                kwargs.update(taken)
        return construct(cls, args, positional, kwargs)

    def _with_assets(self, path: str, args: Arguments) -> CoreTimetable:
        kwargs = args.take("assets", _asset_condition, required=True)
        if path != _ASSET_AND_TIME:
            kwargs.update(args.take("batch_asset_events", _boolean))
        if path in _NESTING:
            kwargs.update(args.take_nested(_NESTED_TIMETABLE, self._nested, required=True))
        if path == _PARTITIONED:
            kwargs.update(self._partition_mappers(args))
        cls = {
            _ASSET_TRIGGERED: core_simple.AssetTriggeredTimetable,
            _ASSET_OR_TIME: core_assets.AssetOrTimeSchedule,
            _ASSET_AND_TIME: core_assets.AssetAndTimeSchedule,
            _PARTITIONED: core_simple.PartitionedAssetTimetable,
        }[path]
        return construct(cls, args, [], kwargs)

    def _nested(self, envelope: Any, location: str) -> CoreTimetable:
        inner = self.timetable(envelope, location, nested=True)
        if isinstance(inner, NullTimetable):
            raise ValueError(
                f"Invalid timetable at {location}: a timetable that never schedules cannot take assets"
            )
        return coerce_to_core_timetable(inner)

    def _partition_mappers(self, args: Arguments) -> dict[str, Any]:
        kwargs: dict[str, Any] = {}
        if default := args.take_nested(DEFAULT_MAPPER, self._built_mapper):
            kwargs["default_partition_mapper"] = default[DEFAULT_MAPPER]
        config: dict[SerializedAssetBase, CorePartitionMapper] = {}
        for index, (asset, _) in enumerate(args.take(MAPPER_CONFIG, _mapper_pairs).get(MAPPER_CONFIG, ())):
            try:
                key = _asset_condition(asset)
            except ValueError as e:
                raise args.error(f"{MAPPER_CONFIG}/{index}/0 {e}") from None
            config[key] = self._built_mapper(None, f"{args.nested_location(MAPPER_CONFIG, index)}/1")
        if config:
            kwargs["partition_mapper_config"] = config
        return kwargs

    def _built_mapper(self, _envelope: Any, location: str) -> CorePartitionMapper:
        return _core_mapper(self._mapper_at(location))
