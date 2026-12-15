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
Find the assets a language SDK declares in a Dag, and give them the name and URI a Python ``Asset`` gets.

An SDK sends the URI as its author wrote it, and leaves out the name or the URI when it equals the other.
The Dag processor fills the missing one, runs the checks of ``Asset``, and writes back the normalized URI, so
the same asset defined in Python and in an SDK has the same key.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import attrs

from airflow.configuration import conf
from airflow.dag_processing.post_parse.builders.envelope import KWARGS
from airflow.dag_processing.post_parse.builders.mappers import MAPPER_CONFIG, PARTITIONED_ASSET_TIMETABLE
from airflow.dag_processing.post_parse.builders.timetables import ASSET_TIMETABLES
from airflow.serialization.enums import DagAttributeTypes, Encoding

_TYPE = Encoding.TYPE.value
_VAR = Encoding.VAR.value
_MAX_LENGTH = 1500
_RESERVED_NAMES = ("self", "context")


@attrs.frozen
class DeclaredWatcherTrigger:
    """The trigger of an asset watcher in the raw data of a Dag, as an SDK writes it."""

    location: str
    """JSON pointer to the watcher's ``trigger``, from the ``dag`` object."""
    watcher: dict[str, Any]
    """The watcher in the Dag data, whose ``trigger`` a step replaces."""
    classpath: str
    kwargs: dict[str, Any]
    queue: str | None


@attrs.frozen
class DeclaredAsset:
    """A concrete asset in the raw data of a Dag."""

    location: str
    """JSON pointer to the asset's fields, from the ``dag`` object."""
    fields: dict[str, Any]
    """The asset's fields in the Dag data, which a step changes in place."""


def iter_declared_assets(dag: dict[str, Any]) -> Iterator[DeclaredAsset]:
    """
    Yield each concrete asset the Dag schedules on or declares as a task inlet or outlet.

    *dag* is the ``dag`` object of the Dag data. It reads a timetable in the stored form, an envelope with the
    asset condition and the partition mapper config in its ``__var``, and in the form an SDK writes, an
    envelope with them in its ``__kwargs``. A reference or an alias has no URI to normalize, so it is not
    yielded.
    """
    if isinstance(timetable := dag.get("timetable"), dict):
        yield from _timetable_assets(timetable)
    for position, encoded in enumerate(dag.get("tasks") or ()):
        task = encoded[_VAR]
        # A mapped task keeps its inlets and outlets in its partial arguments.
        mapped = bool(task.get("_is_mapped"))
        ports = (task.get("partial_kwargs") or {}) if mapped else task
        base = f"/tasks/{position}/{_VAR}" + ("/partial_kwargs" if mapped else "")
        for port in ("inlets", "outlets"):
            for index, item in enumerate(ports.get(port) or ()):
                if _is_wrapped_asset(item):
                    yield DeclaredAsset(f"{base}/{port}/{index}/{_VAR}", item[_VAR])


def _timetable_assets(timetable: dict[str, Any]) -> Iterator[DeclaredAsset]:
    if isinstance(var := timetable.get(_VAR), dict):
        base = f"/timetable/{_VAR}"
        yield from _condition_assets(var.get("asset_condition"), f"{base}/asset_condition")
        yield from _mapper_config_assets(
            var.get("partition_mapper_config"), f"{base}/partition_mapper_config"
        )
    kwargs = timetable.get(KWARGS)
    if isinstance(kwargs, dict) and timetable.get(_TYPE) in ASSET_TIMETABLES:
        base = f"/timetable/{KWARGS}"
        yield from _condition_assets(kwargs.get("assets"), f"{base}/assets")
        if timetable[_TYPE] == PARTITIONED_ASSET_TIMETABLE:
            yield from _mapper_config_assets(kwargs.get(MAPPER_CONFIG), f"{base}/{MAPPER_CONFIG}")


def _mapper_config_assets(pairs: Any, location: str) -> Iterator[DeclaredAsset]:
    if not isinstance(pairs, (list, tuple)):
        return
    for index, pair in enumerate(pairs):
        if isinstance(pair, (list, tuple)) and pair:
            yield from _condition_assets(pair[0], f"{location}/{index}/0")


def iter_watcher_triggers(dag: dict[str, Any]) -> Iterator[DeclaredWatcherTrigger]:
    """
    Yield the trigger of each asset watcher of a concrete asset that the Dag schedules on or declares.

    An SDK writes a trigger as ``{"classpath", "kwargs", "queue"}``, with ``kwargs`` the constructor
    arguments of the class.

    :raises ValueError: when a watcher or its trigger is not that shape, naming where it sits.
    """
    for asset in iter_declared_assets(dag):
        watchers = asset.fields.get("watchers")
        if watchers is None:
            continue
        if not isinstance(watchers, list):
            raise ValueError(f"Invalid asset at {asset.location}: watchers must be a list")
        for index, watcher in enumerate(watchers):
            location = f"{asset.location}/watchers/{index}"
            try:
                yield _read_watcher_trigger(watcher, f"{location}/trigger")
            except ValueError as e:
                raise ValueError(f"Invalid asset watcher at {location}: {e}") from None


def _read_watcher_trigger(watcher: Any, location: str) -> DeclaredWatcherTrigger:
    if not isinstance(watcher, dict) or not isinstance(watcher.get("name"), str) or not watcher["name"]:
        raise ValueError("a watcher needs a name")
    trigger = watcher.get("trigger")
    if not isinstance(trigger, dict):
        raise ValueError("a watcher needs a trigger")
    classpath, kwargs, queue = trigger.get("classpath"), trigger.get("kwargs", {}), trigger.get("queue")
    if not isinstance(classpath, str) or not classpath:
        raise ValueError("a trigger needs the classpath of its class")
    if not isinstance(kwargs, dict):
        raise ValueError("the kwargs of a trigger must be a map")
    if queue is not None and not isinstance(queue, str):
        raise ValueError("the queue of a trigger must be a string")
    return DeclaredWatcherTrigger(
        location=location, watcher=watcher, classpath=classpath, kwargs=kwargs, queue=queue
    )


def _is_wrapped_asset(item: Any) -> bool:
    return (
        isinstance(item, dict)
        and item.get(_TYPE) == DagAttributeTypes.ASSET
        and isinstance(item.get(_VAR), dict)
    )


def _condition_assets(node: Any, location: str) -> Iterator[DeclaredAsset]:
    if not isinstance(node, dict):
        return
    match node.get(_TYPE):
        case DagAttributeTypes.ASSET:
            yield DeclaredAsset(location, node)
        case DagAttributeTypes.ASSET_ALL | DagAttributeTypes.ASSET_ANY:
            for index, child in enumerate(node.get("objects") or ()):
                yield from _condition_assets(child, f"{location}/objects/{index}")


def read_asset_key(fields: dict[str, Any]) -> tuple[str, str]:
    """
    Return the name and the raw URI of an asset, with the one the SDK left out taken from the other.

    :raises ValueError: when the asset has neither, or its name is not valid.
    """
    name, uri = fields.get("name"), fields.get("uri")
    if name is None and uri is None:
        raise ValueError("Asset requires either 'name' or 'uri'")
    if name is None:
        name = uri
    elif uri is None:
        uri = name
    name = _check_identifier("name", name)
    if name in _RESERVED_NAMES:
        raise ValueError(f"prohibited name for asset: {name}")
    if not isinstance(uri, str):
        raise ValueError("Asset uri must be a string")
    return name, uri


def complete_asset(fields: dict[str, Any], name: str, uri: str) -> None:
    """
    Set the name and the normalized *uri* of an asset, and the group and extra a Python ``Asset`` defaults.

    :raises ValueError: when the URI or the group is not valid.
    """
    _check_identifier("uri", uri)
    group = fields.get("group")
    if group is None:
        group = "asset"
    _check_identifier("group", group, allow_empty=True)
    fields.update({"name": name, "uri": uri, "group": group, "extra": fields.get("extra") or {}})


def _check_identifier(attribute: str, value: Any, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise ValueError(f"Asset {attribute} must be a string")
    if len(value) > _MAX_LENGTH:
        raise ValueError(f"Asset {attribute} cannot exceed {_MAX_LENGTH} characters")
    if value.isspace():
        raise ValueError(f"Asset {attribute} cannot be just whitespace")
    if conf.get("database", "sql_alchemy_conn", fallback="").startswith("mysql") and not value.isascii():
        raise ValueError(f"Asset {attribute} must only consist of ASCII characters")
    if not value and not allow_empty:
        raise ValueError(f"Asset {attribute} cannot be empty")
    return value
