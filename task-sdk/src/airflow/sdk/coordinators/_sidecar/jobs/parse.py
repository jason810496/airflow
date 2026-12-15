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
The parse job of the Python sidecar that the Dag processor runs while it parses a Dag file of a language SDK.

A language SDK writes values that only Python can resolve, such as an asset URI that a provider's handler
normalizes. The Dag processor collects these requests from every Dag of a file, and sends them in one
``ResolveParseRequests`` call. The sidecar answers each request on its own, so a failing request does not fail
the others. The reply lists one answer per request, in the order of the requests.

A request names where its value sits in the Dag with ``location``, a JSON pointer that the Dag processor uses
to put the answer back. The sidecar does not read it.
"""

from __future__ import annotations

import re
import warnings
from collections.abc import Callable
from typing import TYPE_CHECKING, Annotated, Any, Literal, cast

from pydantic import BaseModel, Field

from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallError

if TYPE_CHECKING:
    from airflow.sdk.coordinators._sidecar.context import SidecarContext


class NormalizeAssetUri(BaseModel):
    """Normalize an asset URI with the handler of its scheme, as ``Asset`` does."""

    uri: str = Field(repr=False)
    location: str
    type: Literal["NormalizeAssetUri"] = "NormalizeAssetUri"


class BuildTimetableRef(BaseModel):
    """Construct the timetable class ``import_path`` with ``kwargs``."""

    import_path: str
    kwargs: dict[str, Any] = Field(repr=False)
    location: str
    type: Literal["BuildTimetableRef"] = "BuildTimetableRef"


class BuildPartitionMapperRef(BaseModel):
    """Construct the partition mapper class ``import_path`` with ``kwargs``."""

    import_path: str
    kwargs: dict[str, Any] = Field(repr=False)
    location: str
    type: Literal["BuildPartitionMapperRef"] = "BuildPartitionMapperRef"


class BuildWatcherTrigger(BaseModel):
    """Construct the asset watcher trigger class ``classpath`` with ``kwargs``, for the triggerer ``queue``."""

    classpath: str
    kwargs: dict[str, Any] = Field(repr=False)
    queue: str | None = None
    location: str
    type: Literal["BuildWatcherTrigger"] = "BuildWatcherTrigger"


class BuildSyncCallbackRef(BaseModel):
    """Construct the ``SyncCallback`` that runs ``path`` with ``kwargs``, on ``executor`` and ``queue`` when set."""

    path: str
    kwargs: dict[str, Any] = Field(repr=False)
    executor: str | None = None
    queue: str | None = None
    location: str
    type: Literal["BuildSyncCallbackRef"] = "BuildSyncCallbackRef"


class BuildAsyncCallbackRef(BaseModel):
    """Construct the ``AsyncCallback`` that runs ``path`` with ``kwargs`` in the triggerer, on ``queue`` when set."""

    path: str
    kwargs: dict[str, Any] = Field(repr=False)
    queue: str | None = None
    location: str
    type: Literal["BuildAsyncCallbackRef"] = "BuildAsyncCallbackRef"


class BuildDeadlineReferenceRef(BaseModel):
    """Construct the deadline reference class ``path`` that a plugin registers, with ``kwargs``."""

    path: str
    kwargs: dict[str, Any] = Field(repr=False)
    location: str
    type: Literal["BuildDeadlineReferenceRef"] = "BuildDeadlineReferenceRef"


SidecarRequest = Annotated[
    NormalizeAssetUri
    | BuildTimetableRef
    | BuildPartitionMapperRef
    | BuildWatcherTrigger
    | BuildSyncCallbackRef
    | BuildAsyncCallbackRef
    | BuildDeadlineReferenceRef,
    Field(discriminator="type"),
]


class NormalizedAssetUri(BaseModel):
    """The answer to ``NormalizeAssetUri``."""

    uri: str = Field(repr=False)
    type: Literal["NormalizedAssetUri"] = "NormalizedAssetUri"


class BuiltTimetable(BaseModel):
    """The answer to ``BuildTimetableRef``: the stored form of the timetable."""

    envelope: dict[str, Any] = Field(repr=False)
    type: Literal["BuiltTimetable"] = "BuiltTimetable"


class BuiltPartitionMapper(BaseModel):
    """The answer to ``BuildPartitionMapperRef``: the stored form of the partition mapper."""

    envelope: dict[str, Any] = Field(repr=False)
    type: Literal["BuiltPartitionMapper"] = "BuiltPartitionMapper"


class BuiltWatcherTrigger(BaseModel):
    """The answer to ``BuildWatcherTrigger``: the stored form of the trigger."""

    trigger: dict[str, Any] = Field(repr=False)
    type: Literal["BuiltWatcherTrigger"] = "BuiltWatcherTrigger"


class BuiltCallback(BaseModel):
    """The answer to ``BuildSyncCallbackRef`` and ``BuildAsyncCallbackRef``: the stored form of the callback."""

    callback: dict[str, Any] = Field(repr=False)
    type: Literal["BuiltCallback"] = "BuiltCallback"


class BuiltDeadlineReference(BaseModel):
    """The answer to ``BuildDeadlineReferenceRef``: the stored form of the reference."""

    reference: dict[str, Any] = Field(repr=False)
    type: Literal["BuiltDeadlineReference"] = "BuiltDeadlineReference"


class RequestError(BaseModel):
    """The answer to a request that failed, which fails only the Dag that asked for it."""

    error: str
    type: Literal["RequestError"] = "RequestError"


_Answer = (
    NormalizedAssetUri
    | BuiltTimetable
    | BuiltPartitionMapper
    | BuiltWatcherTrigger
    | BuiltCallback
    | BuiltDeadlineReference
    | RequestError
)
ParseReply = Annotated[_Answer, Field(discriminator="type")]


class ParseReplies(BaseModel):
    """The reply to a ``ResolveParseRequests`` call."""

    replies: list[ParseReply] = Field(repr=False)
    """One answer per request, in the order of the requests."""


class ParseSidecarError(SidecarCallError):
    """A parse call failed in the Python sidecar, or was never answered."""


class ResolveParseRequests(SidecarCall[ParseReplies]):
    """Answer every request of one Dag file, within ``timeout`` seconds when it is set."""

    requests: list[SidecarRequest] = Field(repr=False)
    timeout: float | None = None
    type: Literal["ResolveParseRequests"] = "ResolveParseRequests"
    error_type = ParseSidecarError

    def get_timeout(self) -> float | None:
        return self.timeout


def _normalize_asset_uri(request: NormalizeAssetUri) -> NormalizedAssetUri:
    from airflow.sdk.definitions.asset import _sanitize_uri

    return NormalizedAssetUri(uri=_sanitize_uri(request.uri))


def _build_watcher_trigger(request: BuildWatcherTrigger) -> BuiltWatcherTrigger:
    """
    Construct the trigger of an asset watcher and return the form a Python Dag stores for it.

    The class must be a ``BaseEventTrigger``, which is checked before it is constructed. The constructor may
    not warn that an argument the Dag author passed is deprecated. The stored queue is the one of the
    reference, or the trigger's own when the reference has none, and the two may not differ.
    """
    from airflow.sdk._shared.module_loading import import_string
    from airflow.sdk.coordinators._sidecar.jobs.python_kwargs import decode_python_kwargs

    # The parse sidecar runs in the Dag processor, which has airflow-core installed.
    from airflow.serialization.encoders import encode_trigger  # noqa: SDK002
    from airflow.triggers.base import BaseEventTrigger  # noqa: SDK002

    trigger_class = import_string(request.classpath)
    if not (isinstance(trigger_class, type) and issubclass(trigger_class, BaseEventTrigger)):
        raise TypeError(f"{request.classpath} is not a BaseEventTrigger, which an asset watcher needs")
    kwargs = decode_python_kwargs(request.kwargs)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        trigger = trigger_class(**kwargs)
    if deprecation := _find_deprecated_argument(caught, kwargs):
        raise ValueError(deprecation)
    own_queue = getattr(trigger, "queue", None)
    if request.queue is not None and own_queue is not None and request.queue != own_queue:
        raise ValueError(f"The reference has the queue {request.queue!r} but its trigger has {own_queue!r}")
    stored = encode_trigger(trigger)
    if request.queue is not None:
        stored["queue"] = request.queue
    return BuiltWatcherTrigger(trigger=stored)


def _build_timetable(request: BuildTimetableRef) -> BuiltTimetable:
    """
    Construct a timetable class and return the form a Python Dag stores for it.

    The class is one of core or one that a plugin registers, and any other path is refused before it is
    imported. It must be a timetable, which is checked before it is constructed.
    """
    # The parse sidecar runs in the Dag processor, which has airflow-core installed, so it may import core.
    from airflow.sdk._shared.module_loading import import_string
    from airflow.sdk.coordinators._sidecar.jobs.python_kwargs import decode_python_kwargs
    from airflow.serialization.encoders import encode_timetable  # noqa: SDK002
    from airflow.serialization.helpers import (  # noqa: SDK002
        find_registered_custom_timetable,
        is_core_timetable_import_path,
    )
    from airflow.timetables.base import Timetable  # noqa: SDK002

    if is_core_timetable_import_path(request.import_path):
        timetable_class = import_string(request.import_path)
    else:
        timetable_class = find_registered_custom_timetable(request.import_path)
    # Timetable is a protocol with attributes, which issubclass does not take, and a plugin subclasses it.
    if not (isinstance(timetable_class, type) and Timetable in timetable_class.__mro__):
        raise TypeError(f"{request.import_path} is not a Timetable")
    timetable = timetable_class(**decode_python_kwargs(request.kwargs))
    return BuiltTimetable(envelope=encode_timetable(timetable))


def _build_partition_mapper(request: BuildPartitionMapperRef) -> BuiltPartitionMapper:
    """
    Construct a partition mapper class and return the form a Python Dag stores for it.

    The class is one of core or one that a plugin registers, and any other path is refused before it is
    imported. It must be a partition mapper, which is checked before it is constructed.
    """
    # The parse sidecar runs in the Dag processor, which has airflow-core installed, so it may import core.
    from airflow.partition_mappers.base import PartitionMapper  # noqa: SDK002
    from airflow.sdk._shared.module_loading import import_string
    from airflow.sdk.coordinators._sidecar.jobs.python_kwargs import decode_python_kwargs
    from airflow.serialization.encoders import encode_partition_mapper  # noqa: SDK002
    from airflow.serialization.helpers import (  # noqa: SDK002
        find_registered_custom_partition_mapper,
        is_core_partition_mapper_import_path,
    )

    if is_core_partition_mapper_import_path(request.import_path):
        mapper_class = import_string(request.import_path)
    else:
        mapper_class = find_registered_custom_partition_mapper(request.import_path)
    if not (isinstance(mapper_class, type) and issubclass(mapper_class, PartitionMapper)):
        raise TypeError(f"{request.import_path} is not a PartitionMapper")
    mapper = mapper_class(**decode_python_kwargs(request.kwargs))
    return BuiltPartitionMapper(envelope=encode_partition_mapper(mapper))


def _build_sync_callback(request: BuildSyncCallbackRef) -> BuiltCallback:
    """
    Construct a ``SyncCallback`` and return the form a Python Dag stores for it.

    The path is imported when it can be, as for a Python Dag, so a name that is not callable is refused.
    """
    from airflow.sdk.coordinators._sidecar.jobs.python_kwargs import decode_python_kwargs
    from airflow.sdk.definitions.callback import SyncCallback
    from airflow.sdk.serde import serialize

    callback = SyncCallback(
        request.path, decode_python_kwargs(request.kwargs), request.executor, queue=request.queue
    )
    return BuiltCallback(callback=cast("dict[str, Any]", serialize(callback)))


def _build_async_callback(request: BuildAsyncCallbackRef) -> BuiltCallback:
    """Construct an ``AsyncCallback`` and return the form a Python Dag stores for it."""
    from airflow.sdk.coordinators._sidecar.jobs.python_kwargs import decode_python_kwargs
    from airflow.sdk.definitions.callback import AsyncCallback
    from airflow.sdk.serde import serialize

    callback = AsyncCallback(request.path, decode_python_kwargs(request.kwargs), queue=request.queue)
    return BuiltCallback(callback=cast("dict[str, Any]", serialize(callback)))


def _build_deadline_reference(request: BuildDeadlineReferenceRef) -> BuiltDeadlineReference:
    """
    Construct a deadline reference class and return the form a Python Dag stores for it.

    The class must be one that a plugin registers, and any other path is refused before it is imported. It
    must be a deadline reference, which is checked before it is constructed.
    """
    # The parse sidecar runs in the Dag processor, which has airflow-core installed, so it may import core.
    from airflow.models.deadline import ReferenceModels  # noqa: SDK002
    from airflow.sdk.coordinators._sidecar.jobs.python_kwargs import decode_python_kwargs
    from airflow.sdk.definitions.deadline import BaseDeadlineReference
    from airflow.serialization.encoders import encode_deadline_reference  # noqa: SDK002
    from airflow.serialization.helpers import find_registered_custom_deadline_reference  # noqa: SDK002

    reference_class = find_registered_custom_deadline_reference(request.path)
    bases = (BaseDeadlineReference, ReferenceModels.BaseDeadlineReference)
    if not (isinstance(reference_class, type) and issubclass(reference_class, bases)):
        raise TypeError(f"{request.path} is not a deadline reference")
    reference = reference_class(**decode_python_kwargs(request.kwargs))
    return BuiltDeadlineReference(reference=encode_deadline_reference(reference))


def _find_deprecated_argument(caught: list[warnings.WarningMessage], kwargs: dict[str, Any]) -> str | None:
    """Return the text of a warning that says an argument the author passed is deprecated."""
    for item in caught:
        text = str(item.message)
        if (
            issubclass(item.category, (DeprecationWarning, UserWarning))
            and "deprecated" in text.lower()
            and any(re.search(rf"\b{re.escape(name)}\b", text) for name in kwargs)
        ):
            return text
    return None


_REQUEST_HANDLERS: dict[type[Any], Callable[[Any], _Answer]] = {
    NormalizeAssetUri: _normalize_asset_uri,
    BuildTimetableRef: _build_timetable,
    BuildPartitionMapperRef: _build_partition_mapper,
    BuildWatcherTrigger: _build_watcher_trigger,
    BuildSyncCallbackRef: _build_sync_callback,
    BuildAsyncCallbackRef: _build_async_callback,
    BuildDeadlineReferenceRef: _build_deadline_reference,
}
"""The function that answers each request type. A request of any other type gets an error."""

router = SidecarRouter()
"""Answers the requests of a Dag file."""


@router.handles(ResolveParseRequests)
def resolve(call: ResolveParseRequests, ctx: SidecarContext) -> ParseReplies:
    return ParseReplies(replies=[_answer(request) for request in call.requests])


def _answer(request: BaseModel) -> _Answer:
    try:
        if (handle := _REQUEST_HANDLERS.get(type(request))) is None:
            raise NotImplementedError(f"{type(request).__name__} is not supported yet")
        return handle(request)
    except Exception as e:
        return RequestError(error=f"{type(e).__name__}: {e}")
