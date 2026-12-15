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
Decode the constructor arguments of a Python reference that a language SDK wrote in a Dag.

A language SDK has no Python objects, so it sends only the values that have a Python counterpart:

- a string, number, boolean or null as the same JSON value, and a list element by element;
- a map as ``{"__type": "dict", "__var": {...}}``, a datetime as ``{"__type": "datetime", "__var": <epoch
  seconds>}`` and a duration as ``{"__type": "timedelta", "__var": <seconds>}``, the tags
  ``BaseSerialization`` writes, at any depth;
- an asset, reference, alias or ``all``/``any`` condition in the stored form of ``encode_asset_like``,
  with or without the ``__var`` wrapper.

Any other value is an error, so a reference never builds an object that a Dag author could not write in Python.
"""

from __future__ import annotations

import datetime
import math
from collections.abc import Callable, Mapping
from typing import Any

from airflow.sdk.definitions.asset import (
    Asset,
    AssetAccessControl,
    AssetAlias,
    AssetAll,
    AssetAny,
)
from airflow.sdk.timezone import from_timestamp

_TYPE = "__type"
_VAR = "__var"
_ASSET_LIKE_TYPES = frozenset({"asset", "asset_alias", "asset_all", "asset_any", "asset_ref"})


def decode_python_kwargs(kwargs: Mapping[str, Any]) -> dict[str, Any]:
    """
    Decode the constructor arguments of a Python reference into the objects Python would pass.

    :raises ValueError: when a value is not one an SDK may send, naming where it sits in *kwargs*.
    """
    return {name: decode_python_value(value, name) for name, value in kwargs.items()}


def decode_python_value(value: Any, path: str = "value") -> Any:
    """Decode one value an SDK sent, as ``decode_python_kwargs`` does for each argument."""
    if value is None or isinstance(value, (str, bool)):
        return value
    if isinstance(value, (int, float)):
        return _check_number(value, path)
    if isinstance(value, list):
        return [decode_python_value(item, f"{path}[{index}]") for index, item in enumerate(value)]
    if isinstance(value, dict):
        return _decode_tagged(value, path)
    raise ValueError(f"{path}: a value of type {type(value).__name__} is not supported")


def _check_number(value: float, path: str) -> float:
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"{path}: NaN and infinite numbers are not supported")
    return value


def _decode_tagged(value: dict[str, Any], path: str) -> Any:
    tag = value.get(_TYPE)
    if not isinstance(tag, str):
        raise ValueError(f"{path}: a map must be wrapped as {{'{_TYPE}': 'dict', '{_VAR}': {{...}}}}")
    if tag in _ASSET_LIKE_TYPES:
        return _decode_asset_like(tag, value, path)
    if _VAR not in value:
        raise ValueError(f"{path}: a {tag!r} value has no {_VAR!r}")
    var = value[_VAR]
    match tag:
        case "dict":
            if not isinstance(var, dict):
                raise ValueError(f"{path}: a 'dict' value must hold a map")
            return {key: decode_python_value(item, f"{path}.{key}") for key, item in var.items()}
        case "datetime":
            return _build(path, from_timestamp, _read_number(var, "datetime", path))
        case "timedelta":
            return _build(path, datetime.timedelta, seconds=_read_number(var, "timedelta", path))
        case _:
            raise ValueError(f"{path}: the value type {tag!r} is not supported")


def _read_number(var: Any, tag: str, path: str) -> float:
    if isinstance(var, bool) or not isinstance(var, (int, float)):
        raise ValueError(f"{path}: a {tag!r} value must hold a number")
    return _check_number(var, path)


def _decode_asset_like(tag: str, value: dict[str, Any], path: str) -> Any:
    fields = value[_VAR] if _VAR in value else {key: item for key, item in value.items() if key != _TYPE}
    if not isinstance(fields, dict):
        raise ValueError(f"{path}: an {tag!r} value must hold a map")
    match tag:
        case "asset":
            if fields.get("watchers"):
                raise ValueError(f"{path}: an asset in a Python reference cannot have watchers")
            return _build(path, _create_asset, fields)
        case "asset_alias":
            return _build(path, AssetAlias, name=fields.get("name"), group=fields.get("group") or "asset")
        case "asset_ref":
            return _build(path, Asset.ref, name=fields.get("name") or "", uri=fields.get("uri") or "")
        case _:
            objects = [
                decode_python_value(item, f"{path}.objects[{index}]")
                for index, item in enumerate(fields.get("objects") or ())
            ]
            return _build(path, AssetAll if tag == "asset_all" else AssetAny, *objects)


def _create_asset(fields: dict[str, Any]) -> Asset:
    kwargs: dict[str, Any] = {key: fields.get(key) for key in ("name", "uri", "group", "extra")}
    if access_control := fields.get("access_control"):
        kwargs["access_control"] = AssetAccessControl(**access_control)
    return Asset(**kwargs)


def _build(path: str, build: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Call *build*, a constructor of Python, and name where the value sits when it rejects it."""
    try:
        return build(*args, **kwargs)
    except (TypeError, ValueError, OverflowError, OSError) as e:
        raise ValueError(f"{path}: {e}") from None
