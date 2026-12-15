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

from collections.abc import Callable
from typing import TYPE_CHECKING, Annotated, Any, Literal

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


SidecarRequest = Annotated[
    NormalizeAssetUri | BuildTimetableRef | BuildPartitionMapperRef | BuildWatcherTrigger,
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


class RequestError(BaseModel):
    """The answer to a request that failed, which fails only the Dag that asked for it."""

    error: str
    type: Literal["RequestError"] = "RequestError"


_Answer = NormalizedAssetUri | BuiltTimetable | BuiltPartitionMapper | BuiltWatcherTrigger | RequestError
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


_REQUEST_HANDLERS: dict[type[Any], Callable[[Any], _Answer]] = {
    NormalizeAssetUri: _normalize_asset_uri,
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
