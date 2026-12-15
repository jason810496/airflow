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

import datetime
import signal
import time
import warnings
from dataclasses import dataclass
from typing import Any
from unittest.mock import patch
from urllib.parse import SplitResult

import pytest

from airflow.example_dags.plugins.custom_partition_mapper import PrefixStripMapper
from airflow.example_dags.plugins.custom_partition_timetable import ScheduledRuntimePartitionTimetable
from airflow.partition_mappers.base import PartitionMapper as CorePartitionMapper
from airflow.partition_mappers.wait_policy import WaitForAll as CoreWaitForAll
from airflow.providers.standard.triggers.file import FileDeleteTrigger, FileTrigger
from airflow.sdk import Asset, StartOfDayMapper
from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.comms import SidecarCallDone, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import parse as parse_job
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuildAsyncCallbackRef,
    BuildDeadlineReferenceRef,
    BuildPartitionMapperRef,
    BuildSyncCallbackRef,
    BuildTimetableRef,
    BuildWatcherTrigger,
    BuiltCallback,
    BuiltDeadlineReference,
    BuiltPartitionMapper,
    BuiltTimetable,
    BuiltWatcherTrigger,
    NormalizeAssetUri,
    NormalizedAssetUri,
    ParseReplies,
    RequestError,
    ResolveParseRequests,
    resolve,
    router,
)
from airflow.sdk.coordinators._sidecar.process import answer_call, build_decoder, read_reply
from airflow.sdk.definitions.callback import AsyncCallback, SyncCallback
from airflow.sdk.definitions.deadline import BaseDeadlineReference
from airflow.sdk.exceptions import AirflowTaskTimeout
from airflow.sdk.serde import serialize
from airflow.sdk.timezone import from_timestamp
from airflow.serialization.encoders import (
    encode_deadline_reference,
    encode_partition_mapper,
    encode_timetable,
    encode_trigger,
)
from airflow.timetables.base import DagRunInfo
from airflow.timetables.trigger import CronTriggerTimetable as CoreCronTriggerTimetable
from airflow.triggers.base import BaseEventTrigger, TriggerEvent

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


class RecordingTrigger(BaseEventTrigger):
    """An event trigger that keeps the arguments it was constructed with, which it stores as they are."""

    def __init__(self, *, queue: str | None = None, **kwargs: Any):
        super().__init__(queue=queue)
        self.kwargs = kwargs

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return f"{__name__}.RecordingTrigger", self.kwargs

    async def run(self):
        yield TriggerEvent({})


class DeprecatingTrigger(RecordingTrigger):
    """An event trigger that warns that its ``legacy`` argument is deprecated, whether it is given or not."""

    def __init__(self, **kwargs: Any):
        super().__init__(**kwargs)
        warnings.warn("`legacy` is deprecated, use `modern`", DeprecationWarning, stacklevel=2)


class NoisyTrigger(RecordingTrigger):
    """An event trigger whose construction warns about something that no argument caused."""

    def __init__(self, **kwargs: Any):
        super().__init__(**kwargs)
        warnings.warn("datetime.utcnow() is deprecated", DeprecationWarning, stacklevel=2)
        warnings.warn("Something else is wrong", UserWarning, stacklevel=2)


def _classpath(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


def _watch(cls: type, *, ref_queue: str | None = None, **kwargs: Any) -> BuildWatcherTrigger:
    return BuildWatcherTrigger(classpath=_classpath(cls), kwargs=kwargs, queue=ref_queue, location="/watcher")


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


def test_a_request_without_a_handler_gets_an_error_and_the_others_are_answered():
    request_ = BuildTimetableRef(import_path="pkg.Timetable", kwargs={}, location="/timetable")

    with patch.dict(parse_job._REQUEST_HANDLERS):
        del parse_job._REQUEST_HANDLERS[BuildTimetableRef]
        replies = _resolve(request_, _uri("gs://bucket/key/"))

    assert replies == [
        RequestError(error="NotImplementedError: BuildTimetableRef is not supported yet"),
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
        BuildSyncCallbackRef(path="pkg.notify", kwargs={"a": 1}, executor="e", queue="q", location="/sync"),
        BuildAsyncCallbackRef(path="pkg.notify_later", kwargs={}, queue="q", location="/async"),
        BuildDeadlineReferenceRef(path="pkg.Reference", kwargs={"batch": "eu"}, location="/reference"),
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
        BuiltCallback,
        BuiltCallback,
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
            BuildSyncCallbackRef(path="pkg.notify", kwargs={"token": "hunter2"}, location="/sync"),
            BuildAsyncCallbackRef(path="pkg.notify_later", kwargs={"token": "hunter2"}, location="/async"),
            BuildDeadlineReferenceRef(
                path="pkg.Reference", kwargs={"token": "hunter2"}, location="/reference"
            ),
        ]
    )
    replies = ParseReplies(
        replies=[
            NormalizedAssetUri(uri="s3://user:hunter2@bucket/key"),
            BuiltCallback(callback={"__data__": {"kwargs": {"token": "hunter2"}}}),
            BuiltDeadlineReference(reference={"token": "hunter2"}),
        ]
    )

    for logged in (repr(call), *map(repr, call.requests), repr(replies), *map(repr, replies.replies)):
        assert "hunter2" not in logged


PREFIX_STRIP = "airflow.example_dags.plugins.custom_partition_mapper.PrefixStripMapper"


class RecordingMapper(CorePartitionMapper):
    """A mapper that stores the Python type of each argument it was constructed with."""

    def __init__(self, **kwargs: Any):
        super().__init__()
        self.kwargs = kwargs

    def to_downstream(self, key: str) -> str:
        return key

    def serialize(self) -> dict[str, Any]:
        return {"types": {name: type(value).__name__ for name, value in self.kwargs.items()}}

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> CorePartitionMapper:
        return cls()


RECORDING = _classpath(RecordingMapper)
CORE_PATH = "airflow.partition_mappers."


def _mapper(path: str, **kwargs: Any) -> BuildPartitionMapperRef:
    return BuildPartitionMapperRef(import_path=path, kwargs=kwargs, location="/mapper")


@pytest.fixture
def plugin_mappers():
    registered = {PREFIX_STRIP: PrefixStripMapper, RECORDING: RecordingMapper}
    with patch(
        "airflow.plugins_manager.get_partition_mapper_plugins", autospec=True, return_value=registered
    ):
        yield


@pytest.mark.usefixtures("plugin_mappers")
class TestBuildPartitionMapperRef:
    def test_a_mapper_of_a_plugin_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(_mapper(PREFIX_STRIP, prefix="eu", separator="/", max_downstream_keys=3))

        expected = encode_partition_mapper(PrefixStripMapper("eu", separator="/", max_downstream_keys=3))
        assert reply == BuiltPartitionMapper(envelope=expected)
        assert reply.model_dump(mode="json")["envelope"] == {
            "__type": PREFIX_STRIP,
            "__var": {"prefix": "eu", "separator": "/", "max_downstream_keys": 3},
        }

    def test_a_mapper_of_core_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(_mapper(f"{CORE_PATH}temporal.StartOfDayMapper", timezone="Europe/Amsterdam"))

        assert reply == BuiltPartitionMapper(
            envelope=encode_partition_mapper(StartOfDayMapper(timezone="Europe/Amsterdam"))
        )

    def test_the_arguments_are_decoded_before_the_class_gets_them(self):
        kwargs = {
            "window": {"__type": "timedelta", "__var": 3},
            "starts": {"__type": "datetime", "__var": 0},
            "tags": {"__type": "dict", "__var": {"a": 1}},
            "keys": ["a", "b"],
            "limit": 2,
        }

        [reply] = _resolve(_mapper(RECORDING, **kwargs))

        assert reply.envelope["__var"] == {
            "types": {
                "window": "timedelta",
                "starts": "DateTime",
                "tags": "dict",
                "keys": "list",
                "limit": "int",
            }
        }

    def test_an_argument_that_python_has_no_value_for_is_an_error_of_its_request(self):
        inner = {"__type": f"{CORE_PATH}identity.IdentityMapper", "__kwargs": {}}

        [reply] = _resolve(_mapper(RECORDING, inner=inner))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith(
            "ValueError: inner: a 'airflow.partition_mappers.identity.IdentityMapper'"
        )

    @pytest.mark.parametrize(
        "path",
        [RECORDING.replace("RecordingMapper", "Other"), "os.system", "no_such_package.Mapper"],
        ids=["a class that no plugin registers", "a function", "a package that does not exist"],
    )
    def test_a_path_that_core_and_the_plugins_do_not_have_is_refused_before_it_is_imported(self, path):
        with patch("airflow.sdk._shared.module_loading.import_string", autospec=True) as import_string:
            [reply] = _resolve(_mapper(path))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("PartitionMapperNotFound: ")
        import_string.assert_not_called()

    def test_a_class_of_core_that_is_not_a_partition_mapper_is_refused_before_it_is_constructed(self):
        with patch.object(CoreWaitForAll, "__init__", autospec=True) as init:
            [reply] = _resolve(_mapper(f"{CORE_PATH}wait_policy.WaitForAll"))

        assert reply == RequestError(
            error="TypeError: airflow.partition_mappers.wait_policy.WaitForAll is not a PartitionMapper"
        )
        init.assert_not_called()

    def test_a_path_of_core_that_is_not_a_class_is_refused(self):
        [reply] = _resolve(_mapper(f"{CORE_PATH}base.annotations"))

        assert reply == RequestError(
            error="TypeError: airflow.partition_mappers.base.annotations is not a PartitionMapper"
        )

    def test_a_module_of_core_that_does_not_exist_is_an_error_of_its_request(self):
        [reply] = _resolve(_mapper(f"{CORE_PATH}nothing.Mapper"))

        assert reply == RequestError(
            error="ModuleNotFoundError: No module named 'airflow.partition_mappers.nothing'"
        )

    def test_a_class_that_cannot_be_constructed_is_an_error_of_its_request(self):
        [abstract, empty] = _resolve(
            _mapper(f"{CORE_PATH}base.PartitionMapper"), _mapper(PREFIX_STRIP, prefix="")
        )

        assert isinstance(abstract, RequestError)
        assert abstract.error.startswith("TypeError: Can't instantiate abstract class PartitionMapper")
        assert empty == RequestError(error="ValueError: prefix must be a non-empty string.")

    def test_a_failing_mapper_does_not_fail_the_others(self):
        replies = _resolve(_mapper("os.system"), _uri("gs://b/one/"), _mapper(PREFIX_STRIP, prefix="eu"))

        assert [type(reply) for reply in replies] == [RequestError, NormalizedAssetUri, BuiltPartitionMapper]


PLUGIN_TIMETABLE = (
    "airflow.example_dags.plugins.custom_partition_timetable.ScheduledRuntimePartitionTimetable"
)
CORE_TIMETABLES = "airflow.timetables."


class RecordingTimetable(ScheduledRuntimePartitionTimetable):
    """A timetable that stores the Python type of each extra argument it was constructed with."""

    def __init__(self, cron: str, *, timezone: str, **kwargs: Any):
        super().__init__(cron, timezone=timezone)
        self.kwargs = kwargs

    def serialize(self) -> dict[str, Any]:
        return {
            **super().serialize(),
            "types": {name: type(value).__name__ for name, value in self.kwargs.items()},
        }


RECORDING_TIMETABLE = _classpath(RecordingTimetable)


def _timetable(path: str, **kwargs: Any) -> BuildTimetableRef:
    return BuildTimetableRef(import_path=path, kwargs=kwargs, location="/timetable")


@pytest.fixture
def plugin_timetables():
    registered = {
        PLUGIN_TIMETABLE: ScheduledRuntimePartitionTimetable,
        RECORDING_TIMETABLE: RecordingTimetable,
    }
    with patch("airflow.plugins_manager.get_timetables_plugins", autospec=True, return_value=registered):
        yield


@pytest.mark.usefixtures("plugin_timetables")
class TestBuildTimetableRef:
    def test_a_timetable_of_a_plugin_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(_timetable(PLUGIN_TIMETABLE, cron="0 5 * * *", timezone="Europe/Amsterdam"))

        expected = encode_timetable(
            ScheduledRuntimePartitionTimetable("0 5 * * *", timezone="Europe/Amsterdam")
        )
        assert reply == BuiltTimetable(envelope=expected)
        assert reply.model_dump(mode="json")["envelope"]["__type"] == PLUGIN_TIMETABLE

    def test_a_timetable_of_core_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(
            _timetable(
                f"{CORE_TIMETABLES}trigger.CronTriggerTimetable",
                cron="@daily",
                timezone="UTC",
                interval={"__type": "timedelta", "__var": 300},
            )
        )

        assert reply == BuiltTimetable(
            envelope=encode_timetable(
                CoreCronTriggerTimetable("@daily", timezone="UTC", interval=datetime.timedelta(minutes=5))
            )
        )

    def test_the_arguments_are_decoded_before_the_class_gets_them(self):
        kwargs = {
            "window": {"__type": "timedelta", "__var": 3},
            "starts": {"__type": "datetime", "__var": 0},
            "tags": {"__type": "dict", "__var": {"a": 1}},
            "keys": ["a", "b"],
            "limit": 2,
        }

        [reply] = _resolve(_timetable(RECORDING_TIMETABLE, cron="@daily", timezone="UTC", **kwargs))

        assert reply.envelope["__var"]["types"] == {
            "window": "timedelta",
            "starts": "DateTime",
            "tags": "dict",
            "keys": "list",
            "limit": "int",
        }

    def test_an_argument_that_python_has_no_value_for_is_an_error_of_its_request(self):
        inner = {"__type": f"{CORE_TIMETABLES}simple.OnceTimetable", "__kwargs": {}}

        [reply] = _resolve(_timetable(RECORDING_TIMETABLE, cron="@daily", timezone="UTC", inner=inner))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("ValueError: inner: a 'airflow.timetables.simple.OnceTimetable'")

    @pytest.mark.parametrize(
        "path",
        [PLUGIN_TIMETABLE.replace("Scheduled", "Other"), "os.system", "no_such_package.Timetable"],
        ids=["a class that no plugin registers", "a function", "a package that does not exist"],
    )
    def test_a_path_that_core_and_the_plugins_do_not_have_is_refused_before_it_is_imported(self, path):
        with patch("airflow.sdk._shared.module_loading.import_string", autospec=True) as import_string:
            [reply] = _resolve(_timetable(path))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("TimetableNotRegistered: ")
        import_string.assert_not_called()

    def test_a_class_of_core_that_is_not_a_timetable_is_refused_before_it_is_constructed(self):
        with patch.object(DagRunInfo, "__init__", autospec=True) as init:
            [reply] = _resolve(_timetable(f"{CORE_TIMETABLES}base.DagRunInfo"))

        assert reply == RequestError(error="TypeError: airflow.timetables.base.DagRunInfo is not a Timetable")
        init.assert_not_called()

    def test_a_path_of_core_that_is_not_a_class_is_refused(self):
        [reply] = _resolve(_timetable(f"{CORE_TIMETABLES}base.annotations"))

        assert reply == RequestError(
            error="TypeError: airflow.timetables.base.annotations is not a Timetable"
        )

    def test_a_module_of_core_that_does_not_exist_is_an_error_of_its_request(self):
        [reply] = _resolve(_timetable(f"{CORE_TIMETABLES}nothing.Timetable"))

        assert reply == RequestError(
            error="ModuleNotFoundError: No module named 'airflow.timetables.nothing'"
        )

    def test_a_class_that_cannot_be_constructed_is_an_error_of_its_request(self):
        [reply] = _resolve(_timetable(PLUGIN_TIMETABLE, cron="@daily"))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("TypeError: ")
        assert "timezone" in reply.error

    def test_a_failing_timetable_does_not_fail_the_others(self):
        replies = _resolve(
            _timetable("os.system"),
            _uri("gs://b/one/"),
            _timetable(PLUGIN_TIMETABLE, cron="@daily", timezone="UTC"),
        )

        assert [type(reply) for reply in replies] == [RequestError, NormalizedAssetUri, BuiltTimetable]


class TestBuildWatcherTrigger:
    def test_a_trigger_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(_watch(FileDeleteTrigger, filepath="/tmp/in.csv", poke_interval=2))

        expected = encode_trigger(FileDeleteTrigger(filepath="/tmp/in.csv", poke_interval=2))
        assert reply == BuiltWatcherTrigger(trigger=expected)
        assert expected == {
            "classpath": "airflow.providers.standard.triggers.file.FileDeleteTrigger",
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
        }

    def test_a_wrapper_is_stored_as_the_trigger_it_wraps(self):
        from airflow.providers.common.messaging.triggers.msg_queue import MessageQueueTrigger

        arguments = {"sqs_queue": "https://sqs.us-east-1.amazonaws.com/1/q", "aws_conn_id": "aws_default"}

        [reply] = _resolve(_watch(MessageQueueTrigger, scheme="sqs", **arguments))

        assert reply.trigger["classpath"] == "airflow.providers.amazon.aws.triggers.sqs.SqsSensorTrigger"
        assert reply.trigger["kwargs"]["sqs_queue"] == arguments["sqs_queue"]
        assert "queue" not in reply.trigger

    @pytest.mark.parametrize(
        "cls",
        [FileTrigger, Asset],
        ids=["a trigger that is not an event trigger", "a class that is not a trigger"],
    )
    def test_a_class_that_is_not_an_event_trigger_is_refused_before_it_is_constructed(self, cls):
        with patch.object(cls, "__init__", autospec=True) as init:
            [reply] = _resolve(_watch(cls, filepath="/tmp/in.csv"))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("TypeError: ")
        assert "is not a BaseEventTrigger" in reply.error
        init.assert_not_called()

    def test_a_path_that_is_not_a_class_is_refused(self):
        [reply] = _resolve(BuildWatcherTrigger(classpath="os.system", kwargs={}, location="/watcher"))

        assert reply == RequestError(
            error="TypeError: os.system is not a BaseEventTrigger, which an asset watcher needs"
        )

    @pytest.mark.parametrize(
        ("classpath", "error"),
        [
            ("no_such_package.Trigger", "ModuleNotFoundError: No module named 'no_such_package'"),
            (
                f"{__name__}.Missing",
                f'ImportError: Module "{__name__}" does not define a "Missing" attribute/class',
            ),
            ("Trigger", "ImportError: Trigger doesn't look like a module path"),
        ],
    )
    def test_a_class_that_cannot_be_imported_is_an_error_of_its_request(self, classpath, error):
        [reply] = _resolve(BuildWatcherTrigger(classpath=classpath, kwargs={}, location="/watcher"))

        assert reply == RequestError(error=error)

    def test_a_failing_trigger_does_not_fail_the_others(self):
        replies = _resolve(_watch(FileTrigger), _uri("gs://b/one/"), _watch(RecordingTrigger, a=1))

        assert [type(reply) for reply in replies] == [RequestError, NormalizedAssetUri, BuiltWatcherTrigger]

    def test_the_arguments_are_decoded_before_the_class_gets_them(self):
        kwargs = {
            "path": "/tmp/in.csv",
            "options": {"__type": "dict", "__var": {"depth": 2, "tags": ["a", "b"]}},
            "since": {"__type": "datetime", "__var": 1_700_000_000.0},
            "every": {"__type": "timedelta", "__var": 90.5},
            "asset": {"__type": "asset", "name": "orders", "uri": "HTTP://example.com/orders/?b=2&a=1"},
        }

        with (
            patch.object(RecordingTrigger, "__init__", autospec=True, return_value=None) as init,
            patch.object(RecordingTrigger, "serialize", autospec=True, return_value=("x.Y", {})),
        ):
            _resolve(_watch(RecordingTrigger, **kwargs))

        received = init.call_args.kwargs
        assert received["path"] == "/tmp/in.csv"
        assert received["options"] == {"depth": 2, "tags": ["a", "b"]}
        assert received["since"] == datetime.datetime(2023, 11, 14, 22, 13, 20, tzinfo=datetime.UTC)
        assert received["every"] == datetime.timedelta(seconds=90.5)
        assert received["asset"] == Asset(name="orders", uri="http://example.com/orders?a=1&b=2")

    def test_an_argument_that_python_has_no_value_for_is_an_error_of_its_request(self):
        [reply] = _resolve(_watch(RecordingTrigger, options={"depth": 2}))

        assert reply == RequestError(
            error="ValueError: options: a map must be wrapped as {'__type': 'dict', '__var': {...}}"
        )

    @pytest.mark.parametrize(
        ("kwargs", "queue", "stored"),
        [
            pytest.param({}, "fast", "fast", id="the queue of the reference"),
            pytest.param({"queue": "slow"}, None, "slow", id="the queue of the trigger"),
            pytest.param({"queue": "same"}, "same", "same", id="the same queue twice"),
            pytest.param({}, None, None, id="no queue"),
        ],
    )
    def test_the_stored_queue_is_the_one_either_side_sets(self, kwargs, queue, stored):
        [reply] = _resolve(_watch(RecordingTrigger, ref_queue=queue, **kwargs))

        assert reply.trigger.get("queue") == stored

    def test_two_different_queues_are_an_error(self):
        [reply] = _resolve(_watch(RecordingTrigger, ref_queue="fast", queue="slow"))

        assert reply == RequestError(
            error="ValueError: The reference has the queue 'fast' but its trigger has 'slow'"
        )

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param({"legacy": "x"}, id="a deprecated argument"),
            pytest.param({"legacy": "x", "other": 1}, id="among others"),
        ],
    )
    def test_a_deprecated_argument_is_an_error(self, kwargs):
        [reply] = _resolve(_watch(DeprecatingTrigger, **kwargs))

        assert reply == RequestError(error="ValueError: `legacy` is deprecated, use `modern`")

    def test_a_deprecation_of_an_argument_the_author_did_not_pass_is_not_an_error(self):
        [reply] = _resolve(_watch(DeprecatingTrigger, other=1))

        assert isinstance(reply, BuiltWatcherTrigger)

    def test_a_warning_that_names_no_argument_of_the_author_is_not_an_error(self):
        [reply] = _resolve(_watch(NoisyTrigger, path="/tmp/in.csv"))

        assert isinstance(reply, BuiltWatcherTrigger)

    @pytest.mark.parametrize(
        "kwargs",
        [{"queue": "https://sqs.us-east-1.amazonaws.com/1/q"}, {"scheme": "sqs", "trigger_queue": "q"}],
    )
    def test_the_deprecated_arguments_of_a_message_queue_trigger_are_an_error(self, kwargs):
        from airflow.providers.common.messaging.triggers.msg_queue import MessageQueueTrigger

        [reply] = _resolve(_watch(MessageQueueTrigger, **kwargs))

        assert isinstance(reply, RequestError)
        assert "is deprecated" in reply.error


def notify(context=None, channel=None): ...


async def notify_later(context=None): ...


NOTIFY = f"{__name__}.notify"
NOTIFY_LATER = f"{__name__}.notify_later"
GREETING = "hello"


def _sync(path: str = NOTIFY, **fields: Any) -> BuildSyncCallbackRef:
    return BuildSyncCallbackRef(path=path, kwargs=fields.pop("kwargs", {}), location="/callback", **fields)


def _async(path: str = NOTIFY_LATER, **fields: Any) -> BuildAsyncCallbackRef:
    return BuildAsyncCallbackRef(path=path, kwargs=fields.pop("kwargs", {}), location="/callback", **fields)


class TestBuildSyncCallbackRef:
    def test_a_callback_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(_sync(kwargs={"channel": "#ops"}, executor="celery", queue="fast"))

        expected = serialize(SyncCallback(NOTIFY, {"channel": "#ops"}, "celery", queue="fast"))
        assert reply == BuiltCallback(callback=expected)
        assert expected["__data__"] == {
            "path": NOTIFY,
            "kwargs": {"channel": "#ops"},
            "executor": "celery",
            "queue": "fast",
        }

    def test_an_unset_queue_is_left_out_as_in_python(self):
        [reply] = _resolve(_sync())

        assert reply.callback["__data__"] == {"path": NOTIFY, "kwargs": {}, "executor": None}

    def test_the_arguments_are_decoded_and_stored_as_python_values(self):
        kwargs = {
            "when": {"__type": "datetime", "__var": 1_700_000_000.0},
            "wait": {"__type": "timedelta", "__var": 90.5},
            "options": {"__type": "dict", "__var": {"depth": 2, "tags": ["a", "b"]}},
        }

        [reply] = _resolve(_sync(kwargs=kwargs))

        expected = SyncCallback(
            NOTIFY,
            {
                "when": from_timestamp(1_700_000_000.0),
                "wait": datetime.timedelta(seconds=90.5),
                "options": {"depth": 2, "tags": ["a", "b"]},
            },
        )
        assert reply == BuiltCallback(callback=serialize(expected))

    def test_a_path_that_cannot_be_imported_is_stored_as_python_stores_it(self):
        [reply] = _resolve(_sync("my_plugin.alerts.notify"))

        assert reply == BuiltCallback(callback=serialize(SyncCallback("my_plugin.alerts.notify")))

    @pytest.mark.parametrize(
        ("request_", "error"),
        [
            pytest.param(
                _sync(kwargs={"context": 1}),
                "ValueError: context is a reserved kwarg for this class",
                id="context",
            ),
            pytest.param(
                _sync(kwargs={"x": {"a": 1}}), "ValueError: x: a map must be wrapped as", id="a bare map"
            ),
            pytest.param(
                _sync("not a dot path"), "ImportError: `not a dot path` doesn't look like", id="bad path"
            ),
            pytest.param(
                _sync(f"{__name__}.GREETING"),
                "AttributeError: Provided callback hello is not callable",
                id="not callable",
            ),
        ],
    )
    def test_a_callback_that_cannot_be_built_is_an_error_of_its_request(self, request_, error):
        [reply] = _resolve(request_)

        assert isinstance(reply, RequestError)
        assert reply.error.startswith(error)

    def test_a_failing_callback_does_not_fail_the_others(self):
        replies = _resolve(_sync("not a dot path"), _uri("gs://b/one/"), _sync())

        assert [type(reply) for reply in replies] == [RequestError, NormalizedAssetUri, BuiltCallback]


class TestBuildAsyncCallbackRef:
    def test_a_callback_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(_async(kwargs={"channel": "#ops"}, queue="triggerer"))

        assert reply == BuiltCallback(
            callback=serialize(AsyncCallback(NOTIFY_LATER, {"channel": "#ops"}, queue="triggerer"))
        )
        assert reply.callback["__data__"] == {
            "path": NOTIFY_LATER,
            "kwargs": {"channel": "#ops"},
            "queue": "triggerer",
        }

    def test_a_callback_that_is_not_awaitable_is_an_error_of_its_request(self):
        [reply] = _resolve(_async(NOTIFY))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("AttributeError: Provided callback")
        assert "is not awaitable" in reply.error

    def test_an_argument_that_python_has_no_value_for_is_an_error_of_its_request(self):
        [reply] = _resolve(_async(kwargs={"x": {"a": 1}}))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("ValueError: x: a map must be wrapped as")


@dataclass
class UpstreamLanded(BaseDeadlineReference):
    """A custom deadline reference that a plugin registers, with an argument to construct it."""

    batch: str = ""
    evaluation_timing = "DAGRUN_QUEUED"

    def serialize_reference(self) -> dict[str, Any]:
        return {"reference_type": self.reference_name, "batch": self.batch}


class NotAReference:
    """A class a plugin registers by mistake, which keeps the arguments it was constructed with."""

    constructed: list[dict[str, Any]] = []

    def __init__(self, **kwargs: Any):
        self.constructed.append(kwargs)


LANDED = _classpath(UpstreamLanded)
NOT_A_REFERENCE = _classpath(NotAReference)


def _reference(path: str = LANDED, **kwargs: Any) -> BuildDeadlineReferenceRef:
    return BuildDeadlineReferenceRef(path=path, kwargs=kwargs, location="/reference")


@pytest.fixture
def plugin_references():
    registered = {LANDED: UpstreamLanded, NOT_A_REFERENCE: NotAReference}
    with patch(
        "airflow.plugins_manager.get_deadline_references_plugins", autospec=True, return_value=registered
    ):
        yield


@pytest.mark.usefixtures("plugin_references")
class TestBuildDeadlineReferenceRef:
    def test_a_reference_of_a_plugin_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(_reference(batch="eu"))

        expected = encode_deadline_reference(UpstreamLanded("eu"))
        assert reply == BuiltDeadlineReference(reference=expected)
        assert expected == {
            "reference_type": "UpstreamLanded",
            "batch": "eu",
            "evaluation_timing": "DAGRUN_QUEUED",
            "__class_path": LANDED,
        }

    def test_the_arguments_are_decoded_before_the_class_gets_them(self):
        [reply] = _resolve(_reference(batch={"__type": "dict", "__var": {"a": 1}}))

        assert reply.reference["batch"] == {"a": 1}

    def test_a_path_no_plugin_registers_is_refused_before_it_is_imported(self):
        [reply] = _resolve(_reference("os.system"))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("DeadlineReferenceNotRegistered: ")
        assert "os.system" in reply.error

    def test_a_built_in_reference_is_not_a_custom_one(self):
        [reply] = _resolve(_reference("airflow.sdk.definitions.deadline.DagRunQueuedAtDeadline"))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("DeadlineReferenceNotRegistered: ")

    def test_a_registered_class_that_is_not_a_deadline_reference_is_refused_before_it_is_constructed(self):
        NotAReference.constructed.clear()

        [reply] = _resolve(_reference(NOT_A_REFERENCE))

        assert reply == RequestError(error=f"TypeError: {NOT_A_REFERENCE} is not a deadline reference")
        assert NotAReference.constructed == []

    def test_a_class_that_cannot_be_constructed_is_an_error_of_its_request(self):
        [reply] = _resolve(_reference(nope=1))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("TypeError: ")

    def test_a_failing_reference_does_not_fail_the_others(self):
        replies = _resolve(_reference("os.system"), _uri("gs://b/one/"), _reference(batch="eu"))

        assert [type(reply) for reply in replies] == [
            RequestError,
            NormalizedAssetUri,
            BuiltDeadlineReference,
        ]
