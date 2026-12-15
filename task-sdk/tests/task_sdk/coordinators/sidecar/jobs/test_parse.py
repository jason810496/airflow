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
"""How the parse job answers the requests that the Dag file of a language SDK makes of Python."""

from __future__ import annotations

import signal
import time
from typing import Any
from unittest.mock import patch
from urllib.parse import SplitResult

import pytest

from airflow.sdk import Asset
from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.comms import SidecarCallDone, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuildPartitionMapperRef,
    BuildTimetableRef,
    BuildWatcherTrigger,
    NormalizeAssetUri,
    NormalizedAssetUri,
    ParseReplies,
    RequestError,
    ResolveParseRequests,
    resolve,
    router,
)
from airflow.sdk.coordinators._sidecar.process import answer_call, build_decoder, read_reply
from airflow.sdk.exceptions import AirflowTaskTimeout

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_CTX = SidecarContext()
_NORMALIZER = "airflow.sdk.definitions.asset._get_uri_normalizer"


def _uri(uri: str, location: str = "/timetable") -> NormalizeAssetUri:
    return NormalizeAssetUri(uri=uri, location=location)


def _resolve(*requests: Any) -> list[Any]:
    return resolve(ResolveParseRequests(requests=list(requests)), _CTX).replies


def _lowercase_bucket(parsed: SplitResult) -> SplitResult:
    return parsed._replace(netloc=parsed.netloc.lower())


@pytest.fixture
def restore_sigalrm():
    """Restore the SIGALRM handler, which a call with a timeout replaces."""
    previous = signal.getsignal(signal.SIGALRM)
    yield
    signal.signal(signal.SIGALRM, previous)


def test_the_job_takes_the_resolve_call():
    assert dict(router.handlers) == {ResolveParseRequests: resolve}
    assert SidecarApp.build(router).call_types == (ResolveParseRequests,)


@pytest.mark.parametrize(
    "uri",
    [
        "HTTP://example.com/a/b/?z=1&a=2#fragment",
        "file:///tmp/data/",
        "x-custom://anything/Goes/",
        "airflow-docs-without-a-scheme",
    ],
)
def test_a_uri_is_normalized_as_an_asset_normalizes_it(uri):
    [reply] = _resolve(_uri(uri))

    assert reply == NormalizedAssetUri(uri=Asset(uri=uri, name="named").uri)


def test_a_uri_goes_through_the_handler_of_its_scheme():
    def normalizer(scheme: str):
        return _lowercase_bucket if scheme == "s3" else None

    with patch(_NORMALIZER, autospec=True, side_effect=normalizer):
        replies = _resolve(_uri("s3://BUCKET/Key/"), _uri("gs://BUCKET/Key/"))

    assert replies == [NormalizedAssetUri(uri="s3://bucket/Key"), NormalizedAssetUri(uri="gs://BUCKET/Key")]


def test_the_user_info_of_a_uri_with_a_password_is_dropped_with_a_warning():
    with pytest.warns(UserWarning, match="should not contain a password"):
        [reply] = _resolve(_uri("s3://user:secret@bucket/key"))

    assert reply == NormalizedAssetUri(uri="s3://bucket/key")


def test_a_failing_request_does_not_fail_the_others():
    replies = _resolve(_uri("gs://b/one/"), _uri("airflow://reserved"), _uri("gs://b/two/"))

    assert replies == [
        NormalizedAssetUri(uri="gs://b/one"),
        RequestError(error="ValueError: Asset scheme 'airflow' is reserved"),
        NormalizedAssetUri(uri="gs://b/two"),
    ]


@pytest.mark.parametrize(
    "request_",
    [
        BuildTimetableRef(import_path="pkg.Timetable", kwargs={}, location="/timetable"),
        BuildPartitionMapperRef(import_path="pkg.Mapper", kwargs={}, location="/mapper"),
        BuildWatcherTrigger(classpath="pkg.Trigger", kwargs={}, location="/trigger"),
    ],
    ids=lambda request_: type(request_).__name__,
)
def test_a_request_without_a_handler_gets_an_error_and_the_others_are_answered(request_):
    replies = _resolve(request_, _uri("gs://bucket/key/"))

    assert replies == [
        RequestError(error=f"NotImplementedError: {type(request_).__name__} is not supported yet"),
        NormalizedAssetUri(uri="gs://bucket/key"),
    ]


def test_a_call_without_requests_is_answered_with_no_replies():
    assert _resolve() == []


def test_the_replies_keep_the_order_of_the_requests():
    uris = [f"gs://bucket/key-{n}/" for n in range(20)]

    replies = _resolve(*(_uri(uri) for uri in uris))

    assert replies == [NormalizedAssetUri(uri=uri.rstrip("/")) for uri in uris]


def test_an_error_of_the_whole_call_is_not_taken_as_the_error_of_one_request():
    with (
        patch(_NORMALIZER, autospec=True, side_effect=AirflowTaskTimeout("call timed out")),
        pytest.raises(AirflowTaskTimeout),
    ):
        _resolve(_uri("gs://bucket/"), _uri("gs://other/"))


@pytest.mark.usefixtures("restore_sigalrm")
def test_a_call_past_its_timeout_fails_as_a_whole():
    def slow(scheme: str):
        time.sleep(30)

    call = ResolveParseRequests(requests=[_uri("gs://bucket/"), _uri("gs://other/")], timeout=0.2)

    with patch(_NORMALIZER, autospec=True, side_effect=slow):
        outcome = answer_call(resolve, call, _CTX)

    assert outcome == SidecarCallFailed(
        error="ResolveParseRequests did not finish within its timeout of 0.2s"
    )


def test_the_timeout_of_the_call_is_the_one_it_carries():
    assert ResolveParseRequests(requests=[]).get_timeout() is None
    assert ResolveParseRequests(requests=[], timeout=7.5).get_timeout() == 7.5


def test_a_call_and_its_reply_cross_the_wire_as_their_types():
    requests = [
        _uri("gs://bucket/"),
        BuildTimetableRef(import_path="pkg.Timetable", kwargs={"n": [1, {"a": None}]}, location="/timetable"),
        BuildPartitionMapperRef(import_path="pkg.Mapper", kwargs={}, location="/mapper"),
        BuildWatcherTrigger(classpath="pkg.Trigger", kwargs={"path": "/x"}, queue="q", location="/trigger"),
    ]
    call = ResolveParseRequests(requests=requests, timeout=3.0)

    decoded = build_decoder(SidecarApp.build(router)).validate_python(call.model_dump(mode="json"))
    replies = ParseReplies(replies=_resolve(*requests))
    read = read_reply(call, SidecarCallDone(reply=replies.model_dump(mode="json")))

    assert decoded == call
    assert [type(request) for request in decoded.requests] == [type(request) for request in requests]
    assert read == replies
    assert [type(reply) for reply in read.replies] == [
        NormalizedAssetUri,
        RequestError,
        RequestError,
        RequestError,
    ]


def test_a_reply_that_names_no_known_type_fails_the_call():
    call = ResolveParseRequests(requests=[_uri("gs://bucket/")])

    outcome = read_reply(call, SidecarCallDone(reply={"replies": [{"type": "Mystery", "uri": "x"}]}))

    assert isinstance(outcome, SidecarCallFailed)
    assert outcome.error.startswith("The Python sidecar answered ResolveParseRequests with an invalid reply")


def test_logging_a_call_or_a_reply_leaves_out_what_it_carries():
    call = ResolveParseRequests(
        requests=[
            _uri("s3://user:hunter2@bucket/key"),
            BuildWatcherTrigger(classpath="pkg.Trigger", kwargs={"token": "hunter2"}, location="/trigger"),
        ]
    )
    replies = ParseReplies(replies=[NormalizedAssetUri(uri="s3://user:hunter2@bucket/key")])

    for logged in (repr(call), repr(call.requests[0]), repr(call.requests[1]), repr(replies)):
        assert "hunter2" not in logged
