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
Build the partition mappers of a Dag from the form a language SDK writes.

An SDK writes a partition mapper, a window or a wait policy as ``{"__type": <import path>, "__kwargs": {...}}``,
with the keyword arguments of the Python constructor. This module constructs a built-in as the class a Python
Dag uses, so the Dag stores the same form. The parse-time Python sidecar constructs a mapper that a plugin
registers, and the caller passes its decoded result in through ``resolve_plugin``. No Dag author's code runs in
the Dag processor.

A location is a JSON pointer from the ``dag`` object, such as ``/timetable/__kwargs/mappers/0/1``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Any

import attrs

from airflow.dag_processing.post_parse.builders.envelope import (
    KWARGS,
    TYPE,
    Check,
    check_integer,
    check_positive_integer,
    check_string,
    check_strings,
    check_timezone,
    construct,
    open_envelope,
)
from airflow.sdk import (
    AllowedKeyMapper,
    ChainMapper,
    FanOutMapper,
    FixedKeyMapper,
    MinimumCount,
    PartitionedAssetTimetable,
    ProductMapper,
    RollupMapper,
    SegmentWindow,
    StartOfDayMapper,
    StartOfHourMapper,
    StartOfMonthMapper,
    StartOfQuarterMapper,
    StartOfWeekMapper,
    StartOfYearMapper,
    Window,
)
from airflow.serialization.encoders import _Serializer

if TYPE_CHECKING:
    from airflow.partition_mappers.base import PartitionMapper as CorePartitionMapper
    from airflow.sdk import PartitionMapper
    from airflow.sdk.definitions.partition_mappers.wait_policy import WaitPolicy

PARTITIONED_ASSET_TIMETABLE = _Serializer.BUILTIN_TIMETABLES[PartitionedAssetTimetable]
"""The import path of the timetable that holds partition mappers."""
DEFAULT_MAPPER = "default_mapper"
"""The argument of ``PARTITIONED_ASSET_TIMETABLE`` with the mapper of the assets that have none of their own."""
MAPPER_CONFIG = "mappers"
"""The argument of ``PARTITIONED_ASSET_TIMETABLE`` with a list of ``[asset, mapper]`` pairs."""

_MAPPERS: dict[str, type[PartitionMapper]] = {
    path: cls for cls, path in _Serializer.BUILTIN_PARTITION_MAPPERS.items()
}
_WINDOWS: dict[str, type[Window]] = {path: cls for cls, path in _Serializer.BUILTIN_WINDOWS.items()}
_WAIT_POLICIES: dict[str, type[WaitPolicy]] = {
    path: cls for cls, path in _Serializer.BUILTIN_WAIT_POLICIES.items()
}

_NESTED_MAPPERS = ("upstream_mapper", "downstream_mapper")
_NESTED_MAPPER_LIST = "mappers"

PluginMapperResolver = Callable[[str], "PartitionMapper | CorePartitionMapper"]
"""Return the mapper that the plugin mapper at a location decoded to."""


@attrs.frozen
class PluginMapperRef:
    """A mapper that a plugin registers, which only the Python sidecar constructs."""

    location: str
    import_path: str
    kwargs: dict[str, Any]


def iter_partition_mappers(dag: dict[str, Any]) -> Iterator[tuple[str, Any]]:
    """
    Yield the location and the envelope of each mapper of the Dag's partitioned asset timetable.

    *dag* is the ``dag`` object of the Dag data. A timetable that is not a partitioned asset timetable in the
    form an SDK writes has none, which includes the stored form.

    :raises ValueError: when the list of mappers is not a list of ``[asset, mapper]`` pairs.
    """
    timetable = dag.get("timetable")
    if not isinstance(timetable, dict) or timetable.get(TYPE) != PARTITIONED_ASSET_TIMETABLE:
        return
    if not isinstance(kwargs := timetable.get(KWARGS), dict):
        return
    base = f"/timetable/{KWARGS}"
    if (default := kwargs.get(DEFAULT_MAPPER)) is not None:
        yield f"{base}/{DEFAULT_MAPPER}", default
    if (pairs := kwargs.get(MAPPER_CONFIG)) is None:
        return
    if not isinstance(pairs, list):
        raise ValueError(
            f"Invalid partition mapper config at {base}/{MAPPER_CONFIG}: expected a list of pairs"
        )
    for index, pair in enumerate(pairs):
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise ValueError(
                f"Invalid partition mapper config at {base}/{MAPPER_CONFIG}/{index}: "
                "expected a pair of an asset and a mapper"
            )
        yield f"{base}/{MAPPER_CONFIG}/{index}/1", pair[1]


def iter_plugin_mappers(envelope: Any, location: str) -> Iterator[PluginMapperRef]:
    """
    Yield each mapper in *envelope*, itself or nested in a built-in one, that is not a built-in.

    :raises ValueError: when an envelope on the way is not the shape an SDK writes.
    """
    path, args = open_envelope(envelope, location, "partition mapper")
    if path not in _MAPPERS:
        yield PluginMapperRef(location=location, import_path=path, kwargs=args.kwargs)
        return
    for name in _NESTED_MAPPERS:
        if (nested := args.kwargs.get(name)) is not None:
            yield from iter_plugin_mappers(nested, args.nested_location(name))
    if isinstance(nested_list := args.kwargs.get(_NESTED_MAPPER_LIST), list):
        for index, nested in enumerate(nested_list):
            yield from iter_plugin_mappers(nested, args.nested_location(_NESTED_MAPPER_LIST, index))


def build_mapper(
    envelope: Any, location: str, resolve_plugin: PluginMapperResolver
) -> PartitionMapper | CorePartitionMapper:
    """
    Construct the partition mapper that *envelope* describes, with the nested ones, windows and wait policies.

    :param location: where the envelope sits, which the errors name.
    :param resolve_plugin: returns the mapper that a plugin mapper at a location decoded to.
    :raises ValueError: when an envelope is not the shape an SDK writes, or a constructor refuses its arguments.
    """
    return _Builder(resolve_plugin).mapper(envelope, location)


def _direction(value: Any) -> Window.Direction:
    try:
        return Window.Direction(value)
    except ValueError:
        raise ValueError("must be 'forward' or 'backward'") from None


_TEMPORAL_MAPPERS = (
    StartOfHourMapper,
    StartOfDayMapper,
    StartOfWeekMapper,
    StartOfMonthMapper,
    StartOfQuarterMapper,
    StartOfYearMapper,
)
_SCALAR_ARGUMENTS: dict[type, dict[str, tuple[Check, bool]]] = {
    FixedKeyMapper: {"downstream_key": (check_string, True)},
    AllowedKeyMapper: {"allowed_keys": (check_strings, True)},
    ProductMapper: {"delimiter": (check_string, False)},
    **{
        cls: {
            "timezone": (check_timezone, False),
            "input_format": (check_string, False),
            "output_format": (check_string, False),
        }
        for cls in _TEMPORAL_MAPPERS
    },
}


class _Builder:
    def __init__(self, resolve_plugin: PluginMapperResolver):
        self._resolve_plugin = resolve_plugin

    def mapper(self, envelope: Any, location: str) -> PartitionMapper | CorePartitionMapper:
        path, args = open_envelope(envelope, location, "partition mapper")
        if (cls := _MAPPERS.get(path)) is None:
            return self._resolve_plugin(location)
        kwargs = args.take("max_downstream_keys", check_positive_integer)
        for name, (check, required) in _SCALAR_ARGUMENTS.get(cls, {}).items():
            kwargs.update(args.take(name, check, required=required))
        positional: list[Any] = []
        if cls in (ChainMapper, ProductMapper):
            positional = [
                self.mapper(item, args.nested_location(_NESTED_MAPPER_LIST, index))
                for index, item in enumerate(args.take_list(_NESTED_MAPPER_LIST, at_least=2))
            ]
        elif cls in (RollupMapper, FanOutMapper):
            kwargs.update(args.take_nested("upstream_mapper", self.mapper, required=True))
            kwargs.update(args.take_nested("window", self.window, required=True))
            if cls is RollupMapper:
                kwargs.update(args.take_nested("wait_policy", self.wait_policy))
            else:
                kwargs.update(args.take_nested("downstream_mapper", self.mapper))
        return construct(cls, args, positional, kwargs)

    def window(self, envelope: Any, location: str) -> Window:
        path, args = open_envelope(envelope, location, "window")
        if (cls := _WINDOWS.get(path)) is None:
            raise args.error(f"{path} is not a built-in window")
        if cls is SegmentWindow:
            kwargs = args.take("segments", check_strings, required=True)
        else:
            kwargs = args.take("direction", _direction)
        return construct(cls, args, [], kwargs)

    def wait_policy(self, envelope: Any, location: str) -> WaitPolicy:
        path, args = open_envelope(envelope, location, "wait policy")
        if (cls := _WAIT_POLICIES.get(path)) is None:
            raise args.error(f"{path} is not a built-in wait policy")
        kwargs = args.take("n", check_integer, required=True) if cls is MinimumCount else {}
        return construct(cls, args, [], kwargs)
