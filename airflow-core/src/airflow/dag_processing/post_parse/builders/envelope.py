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
Read the ``{"__type": <import path>, "__kwargs": {...}}`` envelope a language SDK writes for a Python class.

The builders of timetables, partition mappers, windows and wait policies share it. An envelope names the class
and holds the keyword arguments of its constructor. ``Arguments`` hands out the arguments one by one, each
checked as it is taken, so the builder can refuse the ones it did not expect.

A location is a JSON pointer from the ``dag`` object, such as ``/timetable/__kwargs/timetable``.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from airflow._shared.timezones.timezone import parse_timezone
from airflow.serialization.enums import Encoding

TYPE = Encoding.TYPE.value
KWARGS = "__kwargs"

Check = Callable[[Any], Any]
"""Return the value to construct with, or raise a ``ValueError`` that completes "<name> ..."."""


def check_string(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("must be a string")
    return value


def check_timezone(value: Any) -> str:
    timezone = check_string(value)
    try:
        parse_timezone(timezone)
    except ValueError:
        raise ValueError(f"must be a timezone name, got {timezone!r}") from None
    return timezone


def check_strings(value: Any) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise ValueError("must be a list of strings")
    return value


def check_integer(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("must be an integer")
    return value


def check_positive_integer(value: Any) -> int:
    if check_integer(value) < 1:
        raise ValueError("must be a positive integer")
    return value


class Arguments:
    """The arguments of one envelope, each checked as it is taken, so what is left over can be refused."""

    def __init__(self, kwargs: dict[str, Any], location: str, kind: str):
        self.kwargs = kwargs
        self.location = location
        self._kind = kind
        self._unread = set(kwargs)

    def error(self, message: str) -> ValueError:
        return ValueError(f"Invalid {self._kind} at {self.location}: {message}")

    def nested_location(self, name: str, index: int | None = None) -> str:
        suffix = "" if index is None else f"/{index}"
        return f"{self.location}/{KWARGS}/{name}{suffix}"

    def take(self, name: str, check: Check, *, required: bool = False) -> dict[str, Any]:
        """Return ``{name: value}`` for an argument that is given, and ``{}`` for one that is not."""
        value = self._pop(name, required)
        if value is None:
            return {}
        try:
            return {name: check(value)}
        except ValueError as e:
            raise self.error(f"{name} {e}") from None

    def take_nested(
        self, name: str, build: Callable[[Any, str], Any], *, required: bool = False
    ) -> dict[str, Any]:
        """Return ``{name: object}`` for an argument that holds an envelope, as *build* constructs it."""
        value = self._pop(name, required)
        return {} if value is None else {name: build(value, self.nested_location(name))}

    def take_list(self, name: str, *, at_least: int) -> list[Any]:
        value = self._pop(name, True)
        if not isinstance(value, list) or len(value) < at_least:
            raise self.error(f"{name} must be a list of at least {at_least} envelopes")
        return value

    def finish(self) -> None:
        if self._unread:
            raise self.error(f"unexpected argument {', '.join(repr(name) for name in sorted(self._unread))}")

    def _pop(self, name: str, required: bool) -> Any:
        self._unread.discard(name)
        value = self.kwargs.get(name)
        if value is None and required:
            raise self.error(f"{name} is required")
        return value


def open_envelope(envelope: Any, location: str, kind: str) -> tuple[str, Arguments]:
    """Split an envelope into the import path and the arguments of its class."""
    if not isinstance(envelope, dict) or not isinstance(path := envelope.get(TYPE), str) or not path:
        raise ValueError(
            f"Invalid {kind} at {location}: expected an object with the import path of its class as {TYPE!r}"
        )
    if unknown := envelope.keys() - {TYPE, KWARGS}:
        raise ValueError(f"Invalid {kind} at {location}: unexpected key {', '.join(sorted(unknown))}")
    kwargs = envelope.get(KWARGS)
    if kwargs is None:
        kwargs = {}
    if not isinstance(kwargs, dict):
        raise ValueError(f"Invalid {kind} at {location}: {KWARGS!r} must be an object")
    return path, Arguments(kwargs, location, kind)


def construct(cls: type, args: Arguments, positional: list[Any], kwargs: dict[str, Any]) -> Any:
    """Construct *cls* once every argument is taken, so a constructor error is an error of its envelope."""
    args.finish()
    try:
        return cls(*positional, **kwargs)
    except (TypeError, ValueError) as e:
        raise args.error(str(e)) from None
