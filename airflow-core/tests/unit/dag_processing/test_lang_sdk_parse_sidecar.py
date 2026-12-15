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
"""How the Lang SDK Dag processor sends the requests of a Dag file to the parse-time Python sidecar."""

from __future__ import annotations

import os
import selectors
import signal
import socket
import time
import uuid
from pathlib import Path
from typing import Any, BinaryIO, cast
from unittest.mock import MagicMock, patch

import pytest
import structlog
from structlog.typing import FilteringBoundLogger

from airflow.dag_processing import lang_sdk_processor
from airflow.dag_processing.lang_sdk_processor import _IMPORT_TIMEOUT_SETTING, LangSDKDagFileProcessorProcess
from airflow.dag_processing.post_parse import (
    PostParseContext,
    RawDagStep,
    SidecarRequestFailed,
    collect_requests,
)
from airflow.dag_processing.processor import DagFileParseRequest, DagFileParsingResult
from airflow.sdk import DAG, BaseOperator
from airflow.sdk.coordinators._sidecar.comms import SidecarCallFailed
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuildPartitionMapperRef,
    BuildTimetableRef,
    NormalizeAssetUri,
    NormalizedAssetUri,
    ParseReplies,
    RequestError,
    ResolveParseRequests,
    SidecarRequest,
)
from airflow.sdk.execution_time.supervisor import PsutilTracker
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG

from unit.dag_processing.fake_lang_sdk import (
    FakeCoordinator,
    fake_coordinator,
    play_runtime,
    write_native_file,
)

BUNDLE_NAME = "testing"


def _serialize_dag(dag_id: str, uris: str = "") -> LazyDeserializedDAG:
    """Make a Dag whose description lists the URIs that ``NormalizeDescriptionUris`` asks about."""
    with DAG(dag_id, schedule=None, description=uris or None) as dag:
        BaseOperator(task_id="extract")
    return LazyDeserializedDAG(data=DagSerialization.to_dict(dag))


def _read_uris(data: dict[str, Any]) -> list[str]:
    return [uri for uri in (data["dag"].get("description") or "").split(",") if uri]


class NormalizeDescriptionUris(RawDagStep):
    """A step that has the sidecar normalize each URI in the Dag description, and writes the answers back."""

    def sidecar_requests(self, data: dict[str, Any]) -> list[SidecarRequest]:
        if data["dag"]["dag_id"] == "unreadable":
            raise ValueError("cannot read the URIs")
        return [
            NormalizeAssetUri(uri=uri, location=f"/dag/description/{n}")
            for n, uri in enumerate(_read_uris(data))
        ]

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        if not (uris := _read_uris(data)):
            return
        dag_id = data["dag"]["dag_id"]
        answers = [ctx.sidecar_result(dag_id, f"/dag/description/{n}") for n in range(len(uris))]
        data["dag"]["description"] = ",".join(cast("NormalizedAssetUri", answer).uri for answer in answers)


@pytest.fixture(autouse=True)
def _description_step(monkeypatch):
    monkeypatch.setattr(lang_sdk_processor, "PRE_VALIDATE_STEPS", [NormalizeDescriptionUris()])


class FakeSidecarClient:
    """Stands in for ``SidecarClient``: keeps the call, and lets the test decide when and how it ends."""

    instances: list[FakeSidecarClient] = []

    def __init__(self, **kwargs: Any):
        self.kwargs = kwargs
        self.calls: list[tuple[ResolveParseRequests, Any]] = []
        self.deadline_checks = 0
        self.closed = False
        FakeSidecarClient.instances.append(self)

    def call(self, call, finish) -> None:
        self.calls.append((call, finish))

    def check_deadlines(self) -> None:
        self.deadline_checks += 1

    def close(self) -> None:
        self.closed = True

    @property
    def call_sent(self) -> ResolveParseRequests:
        [(call, _)] = self.calls
        return call

    def answer(self, outcome: ParseReplies | SidecarCallFailed) -> None:
        [(_, finish)] = self.calls
        finish(outcome)


@pytest.fixture
def fake_sidecar(monkeypatch) -> list[FakeSidecarClient]:
    FakeSidecarClient.instances = []
    monkeypatch.setattr(lang_sdk_processor, "SidecarClient", FakeSidecarClient)
    return FakeSidecarClient.instances


def _make_process(**kwargs) -> LangSDKDagFileProcessorProcess:
    return LangSDKDagFileProcessorProcess(
        id=uuid.uuid4(),
        pid=1,
        process=MagicMock(spec=PsutilTracker),
        logger_filehandle=MagicMock(spec=BinaryIO),
        stdin=MagicMock(spec=socket.socket),
        process_log=MagicMock(spec=FilteringBoundLogger),
        selector=MagicMock(spec=selectors.BaseSelector),
        bundle_name=BUNDLE_NAME,
        dag_file_rel_path="dag.native",
        listeners={},
        parse_request=DagFileParseRequest(
            file="/b/dag.native", bundle_path=Path("/b"), bundle_name=BUNDLE_NAME
        ),
        **kwargs,
    )


def _send_result(proc: LangSDKDagFileProcessorProcess, *dags: LazyDeserializedDAG, req_id: int = 1) -> None:
    proc._handle_request(
        DagFileParsingResult(fileloc="/b/dag.native", serialized_dags=list(dags)),
        MagicMock(spec=FilteringBoundLogger),
        req_id,
    )


def _descriptions(proc: LangSDKDagFileProcessorProcess) -> dict[str, str | None]:
    assert proc.parsing_result is not None
    return {dag.dag_id: dag.data["dag"].get("description") for dag in proc.parsing_result.serialized_dags}


@pytest.fixture
def runtime_exited():
    with patch.object(
        LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=0
    ):
        yield


class TestExchange:
    def test_no_sidecar_starts_when_no_step_asks_for_a_request(self, fake_sidecar):
        proc = _make_process()

        _send_result(proc, _serialize_dag("plain"))

        assert fake_sidecar == []
        assert proc.parsing_result.import_errors is None
        assert _descriptions(proc) == {"plain": None}

    def test_the_requests_of_every_dag_go_in_one_call_without_duplicates(self, fake_sidecar):
        proc = _make_process()

        _send_result(
            proc,
            _serialize_dag("north", "gs://b/k/,gs://b/k/,gs://b/k/"),
            _serialize_dag("south", "gs://b/k/,gs://b/other/"),
            _serialize_dag("east", "gs://b/k/"),
        )

        [client] = fake_sidecar
        assert client.kwargs["api_client"] is None
        assert client.kwargs["selector"] is proc.selector
        assert client.kwargs["id"] == proc.id
        assert client.call_sent.requests == [
            NormalizeAssetUri(uri="gs://b/k/", location="/dag/description/0"),
            NormalizeAssetUri(uri="gs://b/other/", location="/dag/description/1"),
        ]
        assert proc.parsing_result is None

    def test_each_location_gets_the_answer_to_its_request(self, fake_sidecar):
        proc = _make_process()
        _send_result(
            proc,
            _serialize_dag("north", "gs://b/k/,gs://b/k/"),
            _serialize_dag("south", "gs://b/other/,gs://b/k/"),
        )

        fake_sidecar[0].answer(
            ParseReplies(replies=[NormalizedAssetUri(uri="gs://b/k"), NormalizedAssetUri(uri="gs://b/other")])
        )
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            assert not proc.is_ready

        assert _descriptions(proc) == {"north": "gs://b/k,gs://b/k", "south": "gs://b/other,gs://b/k"}
        assert proc.parsing_result.import_errors is None
        assert fake_sidecar[0].closed

    @pytest.mark.usefixtures("runtime_exited")
    def test_a_file_whose_runtime_exited_is_ready_only_once_the_reply_arrives(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert not proc.is_ready
        assert not proc.is_ready
        assert proc.parsing_result is None
        assert not fake_sidecar[0].closed

        fake_sidecar[0].answer(ParseReplies(replies=[NormalizedAssetUri(uri="gs://b/k")]))

        assert proc.is_ready
        assert _descriptions(proc) == {"north": "gs://b/k"}
        assert proc.parsing_result.import_errors is None

    @pytest.mark.usefixtures("runtime_exited")
    def test_an_exited_runtime_with_a_result_is_not_an_exit_without_a_result(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert not proc.is_ready

        assert proc.parsing_result is None

    def test_the_deadlines_of_the_sidecar_are_checked_while_the_exchange_runs(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            assert not proc.is_ready
            assert not proc.is_ready

        assert fake_sidecar[0].deadline_checks == 2

    def test_a_request_error_is_an_import_error_for_its_dag_only(self, fake_sidecar):
        proc = _make_process()
        _send_result(
            proc,
            _serialize_dag("bad", "airflow://reserved/"),
            _serialize_dag("good", "gs://b/k/"),
        )

        fake_sidecar[0].answer(
            ParseReplies(
                replies=[
                    RequestError(error="ValueError: Asset scheme 'airflow' is reserved"),
                    NormalizedAssetUri(uri="gs://b/k"),
                ]
            )
        )
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert _descriptions(proc) == {"good": "gs://b/k"}
        assert proc.parsing_result.import_errors == {
            "dag.native": "SidecarRequestFailed: ValueError: Asset scheme 'airflow' is reserved"
        }

    def test_a_step_that_cannot_say_what_it_asks_fails_its_dag_only(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("unreadable", "gs://b/x/"), _serialize_dag("good", "gs://b/k/"))

        assert fake_sidecar[0].call_sent.requests == [
            NormalizeAssetUri(uri="gs://b/k/", location="/dag/description/0")
        ]
        fake_sidecar[0].answer(ParseReplies(replies=[NormalizedAssetUri(uri="gs://b/k")]))
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert _descriptions(proc) == {"good": "gs://b/k"}
        assert proc.parsing_result.import_errors == {"dag.native": "ValueError: cannot read the URIs"}

    @pytest.mark.parametrize(
        "replies",
        [
            pytest.param([], id="too-few"),
            pytest.param([NormalizedAssetUri(uri="a"), NormalizedAssetUri(uri="b")], id="too-many"),
        ],
    )
    def test_a_reply_that_does_not_answer_every_request_is_an_import_error_for_the_file(
        self, fake_sidecar, replies
    ):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        fake_sidecar[0].answer(ParseReplies(replies=replies))
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": f"The parse-time Python sidecar failed: Got {len(replies)} replies for 1 requests"
        }
        assert fake_sidecar[0].closed

    def test_a_failed_call_is_one_import_error_for_the_file(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"), _serialize_dag("south", "gs://b/j/"))

        fake_sidecar[0].answer(SidecarCallFailed(error="The Python sidecar exited before it answered"))
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar failed: The Python sidecar exited before it answered"
        }
        assert fake_sidecar[0].closed

    def test_a_failed_deadline_check_is_one_import_error_for_the_file(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        with (
            patch.object(
                fake_sidecar[0], "check_deadlines", autospec=True, side_effect=RuntimeError("no process")
            ),
            patch.object(
                LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
            ),
        ):
            proc.is_ready

        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar failed: RuntimeError: no process"
        }
        assert fake_sidecar[0].closed

    @pytest.mark.usefixtures("runtime_exited")
    @pytest.mark.parametrize("import_timeout", [None, 30.0])
    def test_a_sidecar_that_cannot_be_created_is_one_import_error_for_the_file(self, import_timeout):
        with patch.object(
            lang_sdk_processor, "SidecarClient", autospec=True, side_effect=OSError("cannot spawn")
        ):
            proc = _make_process()
            proc._import_timeout = import_timeout

            _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert proc._parse_exchange is None
        assert proc.is_ready
        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar failed: OSError: cannot spawn"
        }

    @pytest.mark.usefixtures("runtime_exited")
    @pytest.mark.parametrize("import_timeout", [None, 30.0])
    def test_a_call_that_cannot_be_made_is_one_import_error_for_the_file(self, fake_sidecar, import_timeout):
        proc = _make_process()
        proc._import_timeout = import_timeout

        with patch.object(
            FakeSidecarClient, "call", autospec=True, side_effect=ValueError("cannot encode the call")
        ):
            _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert proc._parse_exchange is None
        assert proc.is_ready
        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar failed: ValueError: cannot encode the call"
        }
        assert fake_sidecar[0].closed

    @pytest.mark.parametrize(
        "failure", [None, "ResolveParseRequests did not finish within its timeout of 4.0s"]
    )
    def test_a_sidecar_past_the_deadline_is_a_timeout_naming_the_setting(self, fake_sidecar, failure):
        proc = _make_process()
        proc._import_timeout = 5.0
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))
        proc._parse_exchange.deadline = time.monotonic() - 1
        if failure:
            fake_sidecar[0].answer(SidecarCallFailed(error=failure))

        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar did not answer within 5.0s, "
            f"the limit set by {_IMPORT_TIMEOUT_SETTING}"
        }
        assert fake_sidecar[0].closed

    def test_the_call_has_what_is_left_of_the_import_timeout(self, fake_sidecar):
        proc = _make_process()
        proc._import_timeout = 30.0

        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert 0 < fake_sidecar[0].call_sent.timeout <= 30.0
        assert proc._parse_exchange.deadline == proc.start_time + 30.0

    def test_the_call_has_no_timeout_without_an_import_timeout(self, fake_sidecar):
        proc = _make_process()

        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert fake_sidecar[0].call_sent.timeout is None
        assert proc._parse_exchange.deadline is None

    def test_an_import_timeout_that_has_passed_is_an_import_error_and_starts_no_sidecar(self, fake_sidecar):
        proc = _make_process()
        proc._import_timeout = 5.0
        proc.start_time = time.monotonic() - 10

        with patch.object(LangSDKDagFileProcessorProcess, "_kill_runtime", autospec=True) as mock_kill:
            _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert fake_sidecar == []
        assert proc.parsing_result.import_errors == {
            "dag.native": f"The Lang-SDK runtime did not parse /b/dag.native within 5.0s, "
            f"the limit set by {_IMPORT_TIMEOUT_SETTING}"
        }
        mock_kill.assert_called_once_with(proc)

    @patch.object(LangSDKDagFileProcessorProcess, "send_msg", autospec=True)
    def test_a_second_parse_result_is_rejected_while_the_exchange_runs(self, mock_send_msg, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        _send_result(proc, _serialize_dag("south", "gs://b/j/"), req_id=2)

        assert len(fake_sidecar) == 1
        assert [r.uri for r in fake_sidecar[0].call_sent.requests] == ["gs://b/k/"]
        assert mock_send_msg.call_args.kwargs["error"].detail == {
            "message": "A parse result was already received"
        }

    @patch.object(LangSDKDagFileProcessorProcess, "_kill_runtime", autospec=True)
    def test_an_invalid_message_while_the_exchange_runs_keeps_the_exchange(self, mock_kill, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        proc._fail_on_invalid_message("not a message")

        assert proc.parsing_result is None
        proc.process_log.warning.assert_called_once_with(
            "Ignoring an invalid message from the Lang-SDK runtime after its parse result",
            error="not a message",
        )
        fake_sidecar[0].answer(ParseReplies(replies=[NormalizedAssetUri(uri="gs://b/k")]))
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert _descriptions(proc) == {"north": "gs://b/k"}
        assert proc.parsing_result.import_errors is None
        mock_kill.assert_called_once_with(proc)

    @patch.object(LangSDKDagFileProcessorProcess, "_kill_runtime", autospec=True)
    def test_the_import_timeout_stops_the_exchange_and_kills_the_runtime(self, mock_kill, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        proc._time_out(5.0, _IMPORT_TIMEOUT_SETTING)

        assert proc.parsing_result.import_errors == {
            "dag.native": f"The parse-time Python sidecar did not answer within 5.0s, "
            f"the limit set by {_IMPORT_TIMEOUT_SETTING}"
        }
        assert fake_sidecar[0].closed
        mock_kill.assert_called_once_with(proc)

    def test_closing_the_process_stops_the_sidecar(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        proc.close()
        proc.close()

        assert fake_sidecar[0].closed

    def test_a_sidecar_that_cannot_be_stopped_does_not_stop_the_close(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        with patch.object(fake_sidecar[0], "close", autospec=True, side_effect=RuntimeError("stuck")):
            proc.close()

        proc.process_log.exception.assert_called_once_with("Failed to stop the parse-time Python sidecar")


class TestPostParseContext:
    @staticmethod
    def _make_context() -> PostParseContext:
        return PostParseContext(bundle_name=BUNDLE_NAME, dag_file_rel_path="dag.native")

    def test_returns_the_answer_to_the_request_of_a_dag_at_a_location(self):
        ctx = self._make_context()
        ctx.sidecar_results[("north", "/timetable")] = NormalizedAssetUri(uri="gs://b/k")

        assert ctx.sidecar_result("north", "/timetable") == NormalizedAssetUri(uri="gs://b/k")

    def test_raises_the_error_of_a_request_that_failed(self):
        ctx = self._make_context()
        ctx.sidecar_results[("north", "/timetable")] = RequestError(error="ValueError: bad URI")

        with pytest.raises(SidecarRequestFailed, match="ValueError: bad URI"):
            ctx.sidecar_result("north", "/timetable")

    def test_names_a_request_that_nobody_made(self):
        ctx = self._make_context()
        ctx.sidecar_results[("north", "/timetable")] = NormalizedAssetUri(uri="gs://b/k")

        with pytest.raises(KeyError, match="No Python sidecar request of Dag 'south' at '/timetable'"):
            ctx.sidecar_result("south", "/timetable")

    def test_does_not_share_answers_with_another_context(self):
        first, second = self._make_context(), self._make_context()

        first.sidecar_results[("north", "/timetable")] = NormalizedAssetUri(uri="gs://b/k")

        assert second.sidecar_results == {}


class TestCollectRequests:
    def test_maps_each_dag_and_location_to_one_of_the_distinct_requests(self):
        north = _serialize_dag("north", "gs://b/k/,gs://b/j/")
        south = _serialize_dag("south", "gs://b/j/")

        requests = collect_requests([north, south], [NormalizeDescriptionUris()])

        assert [r.uri for r in requests.requests] == ["gs://b/k/", "gs://b/j/"]
        assert requests.indices == {
            ("north", "/dag/description/0"): 0,
            ("north", "/dag/description/1"): 1,
            ("south", "/dag/description/0"): 1,
        }
        assert requests.errors == {}

    def test_keeps_the_same_value_with_a_different_key_order_as_one_request(self):
        class AskTwice(RawDagStep):
            def sidecar_requests(self, data):
                dag_id = data["dag"]["dag_id"]
                kwargs = {"a": 1, "b": [1, 2]} if dag_id == "north" else {"b": [1, 2], "a": 1}
                return [BuildTimetableRef(import_path="pkg.T", kwargs=kwargs, location="/timetable")]

            def apply(self, data, ctx):
                pass

        requests = collect_requests([_serialize_dag("north"), _serialize_dag("south")], [AskTwice()])

        assert len(requests.requests) == 1
        assert requests.indices == {("north", "/timetable"): 0, ("south", "/timetable"): 0}

    def test_keeps_values_that_differ_as_separate_requests(self):
        class Ask(RawDagStep):
            def sidecar_requests(self, data):
                dag_id = data["dag"]["dag_id"]
                return [
                    BuildTimetableRef(import_path="pkg.T", kwargs={"dag": dag_id}, location="/timetable"),
                    BuildPartitionMapperRef(import_path="pkg.T", kwargs={"dag": dag_id}, location="/mapper"),
                ]

            def apply(self, data, ctx):
                pass

        requests = collect_requests([_serialize_dag("north"), _serialize_dag("south")], [Ask()])

        assert len(requests.requests) == 4

    def test_a_dag_asking_twice_for_one_location_is_an_error_for_that_dag(self):
        class AskTwice(RawDagStep):
            def sidecar_requests(self, data):
                return [NormalizeAssetUri(uri="gs://b/k/", location="/x")] * 2

            def apply(self, data, ctx):
                pass

        requests = collect_requests([_serialize_dag("north")], [AskTwice()])

        assert requests.requests == []
        assert str(requests.errors[0]) == "Two Python sidecar requests of Dag 'north' point at '/x'"

    def test_a_dag_id_used_twice_is_an_error_for_the_second_dag(self):
        requests = collect_requests(
            [_serialize_dag("same", "gs://b/k/"), _serialize_dag("same", "gs://b/j/")],
            [NormalizeDescriptionUris()],
        )

        assert [r.uri for r in requests.requests] == ["gs://b/k/"]
        assert list(requests.errors) == [1]


@pytest.fixture(autouse=False)
def _coordinator():
    with fake_coordinator():
        yield


def _get_open_fds() -> set[int]:
    # Without /proc, as on macOS, this is empty, so the leak check passes trivially.
    return {int(fd) for fd in os.listdir("/proc/self/fd")} if os.path.isdir("/proc/self/fd") else set()


def _run(tmp_path: Path, *dags: LazyDeserializedDAG) -> LangSDKDagFileProcessorProcess:
    """Parse ``dag.native`` outside the Dag processor, and return the process once it is closed."""
    fds_before = _get_open_fds()
    with patch.object(FakeCoordinator, "parse_dag", autospec=True) as mock_parse_dag:

        def reply(request, comms):
            return DagFileParsingResult(fileloc=request.file, serialized_dags=list(dags))

        mock_parse_dag.side_effect = play_runtime(reply)
        with patch.object(
            LangSDKDagFileProcessorProcess,
            "close",
            autospec=True,
            side_effect=LangSDKDagFileProcessorProcess.close,
        ) as mock_close:
            LangSDKDagFileProcessorProcess.run(
                path=write_native_file(tmp_path / "dag.native"),
                bundle_path=tmp_path,
                bundle_name=BUNDLE_NAME,
                dag_file_rel_path="dag.native",
                logger=structlog.get_logger(),
            )
    [proc] = [c.args[0] for c in mock_close.call_args_list]
    assert _get_open_fds() <= fds_before
    return proc


@pytest.mark.usefixtures("_coordinator")
class TestRealSidecar:
    """A real parse-time sidecar process, which the forked test process inherits the patches of."""

    def test_the_uris_of_a_file_are_normalized_by_the_sidecar(self, tmp_path):
        proc = _run(
            tmp_path,
            _serialize_dag("north", "HTTP://example.com/a/?b=2&a=1,gs://b/k/"),
            _serialize_dag("south", "gs://b/k/,x-custom://Anything/"),
        )

        assert proc.parsing_result.import_errors is None
        assert _descriptions(proc) == {
            "north": "http://example.com/a?a=1&b=2,gs://b/k",
            "south": "gs://b/k,x-custom://Anything/",
        }
        assert proc._sidecar_client is None
        assert not proc._open_sockets

    def test_a_uri_the_sidecar_refuses_fails_its_dag_only(self, tmp_path):
        proc = _run(
            tmp_path, _serialize_dag("bad", "airflow://reserved"), _serialize_dag("good", "gs://b/k/")
        )

        assert _descriptions(proc) == {"good": "gs://b/k"}
        assert proc.parsing_result.import_errors == {
            "dag.native": "SidecarRequestFailed: ValueError: Asset scheme 'airflow' is reserved"
        }

    def test_a_sidecar_that_crashes_is_one_import_error_for_the_file(self, tmp_path):
        def crash(scheme: str):
            os.kill(os.getpid(), signal.SIGKILL)

        with patch("airflow.sdk.definitions.asset._get_uri_normalizer", autospec=True, side_effect=crash):
            proc = _run(tmp_path, _serialize_dag("north", "gs://b/k/"), _serialize_dag("south", "gs://b/j/"))

        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar failed: The Python sidecar exited before it answered"
        }
        assert proc._sidecar_client is None

    @patch("airflow.settings.get_dagbag_import_timeout", autospec=True, return_value=2)
    def test_a_sidecar_past_the_import_timeout_is_stopped(self, mock_timeout, tmp_path):
        def slow(scheme: str):
            time.sleep(60)

        with patch("airflow.sdk.definitions.asset._get_uri_normalizer", autospec=True, side_effect=slow):
            started = time.monotonic()
            proc = _run(tmp_path, _serialize_dag("north", "gs://b/k/"))

        assert time.monotonic() - started < 30
        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar did not answer within 2.0s, "
            f"the limit set by {_IMPORT_TIMEOUT_SETTING}"
        }
        assert proc._sidecar_client is None

    def test_a_file_without_requests_starts_no_sidecar_process(self, tmp_path):
        with patch.object(lang_sdk_processor, "SidecarClient", autospec=True) as mock_client:
            proc = _run(tmp_path, _serialize_dag("plain"))

        mock_client.assert_not_called()
        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["plain"]
