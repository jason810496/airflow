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
"""The Dag processor runs the callbacks of a Lang SDK Dag through its runtime and its Python references."""

from __future__ import annotations

import contextlib
import datetime
import json
import os
import selectors
import sys
import time
import uuid
from pathlib import Path
from typing import Any
from unittest import mock

import msgspec
import pytest
import structlog
from pydantic import TypeAdapter

from airflow.api_fastapi.execution_api.datamodels import taskinstance as core_models
from airflow.callbacks.callback_requests import (
    DagCallbackRequest,
    DagRunContext,
    EmailRequest,
    TaskCallbackRequest,
)
from airflow.dag_processing import lang_sdk_callback_runner
from airflow.dag_processing.bundles.base import BaseDagBundle
from airflow.dag_processing.dagbag import DagBag
from airflow.dag_processing.lang_sdk_callback_runner import execute_dag_callbacks, execute_task_callbacks
from airflow.dag_processing.processor import (
    DagCallbacksStarted,
    DagFileParseRequest,
    DagFileParsingResult,
    DagFileProcessorProcess,
    _execute_email_callbacks,
    _load_dag_bag,
    _parse_file,
)
from airflow.sdk import DAG, BaseOperator
from airflow.sdk.api.client import Client, VariableOperations
from airflow.sdk.api.datamodels._generated import DagRunState, TaskInstanceState, VariableResponse
from airflow.sdk.definitions.context import CallbackSource
from airflow.sdk.exceptions import AirflowRuntimeError, ErrorType
from airflow.sdk.execution_time import comms, task_runner
from airflow.sdk.execution_time.comms import (
    CommsDecoder,
    DagCallbackStartupDetails,
    ErrorResponse,
    TaskCallbackStartupDetails,
)
from airflow.sdk.execution_time.coordinator import BaseCoordinator, CallbackLaunchError
from airflow.sdk.serde import serialize
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.utils.state import DagRunState as CoreDagRunState, TaskInstanceState as CoreState
from airflow.utils.types import DagRunType

from unit.dag_processing.fake_lang_sdk import FakeCoordinator, fake_coordinator, write_native_file

NOW = datetime.datetime(2026, 12, 15, 10, 0, tzinfo=datetime.UTC)
DAG_ID = "daily_report"
RUN_ID = "manual__2026-12-15"
FILE = "reports.native"

# What the Python references of the tests record.
CALLS: list[dict[str, Any]] = []


def notify(channel, context):
    CALLS.append({"name": "notify", "channel": channel, "context": context})


def archive(context):
    CALLS.append({"name": "archive", "context": context})


def page(when, context):
    CALLS.append({"name": "page", "when": when, "context": context})


def fail(context):
    CALLS.append({"name": "fail"})
    raise RuntimeError("the reference raised")


def _ref(function, **kwargs) -> dict[str, Any]:
    """A stored ``SyncCallback`` as the Dag processor writes it for a Python reference."""
    return {
        "__classname__": "airflow.sdk.definitions.callback.SyncCallback",
        "__version__": 0,
        "__data__": {
            "path": f"{__name__}.{function.__name__}",
            "kwargs": {k: serialize(v) for k, v in kwargs.items()},
            "executor": None,
        },
    }


def _serialize_dag(dag_fields: dict[str, Any] | None = None, **task_fields: Any) -> dict[str, Any]:
    with DAG(DAG_ID, schedule=None) as dag:
        BaseOperator(task_id="load")
    data = DagSerialization.to_dict(dag)
    data["dag"].update(fileloc=f"/dags/{FILE}", relative_fileloc=FILE, **(dag_fields or {}))
    data["dag"]["tasks"][0]["__var"].update(task_fields)
    return data


def _load(dag_fields: dict[str, Any] | None = None, **task_fields: Any):
    return DagSerialization.from_dict(_serialize_dag(dag_fields, **task_fields))


def _dag_run() -> core_models.DagRun:
    return core_models.DagRun(
        dag_id=DAG_ID,
        run_id=RUN_ID,
        logical_date=NOW,
        data_interval_start=NOW,
        data_interval_end=NOW,
        run_after=NOW,
        start_date=NOW,
        end_date=None,
        run_type=DagRunType.MANUAL,
        state=CoreDagRunState.FAILED,
        conf={"region": "eu"},
        consumed_asset_events=[],
        partition_key=None,
    )


def _dag_request(**fields: Any) -> DagCallbackRequest:
    return DagCallbackRequest(
        **{
            "filepath": FILE,
            "bundle_name": "testing",
            "bundle_version": "v1",
            "version_data": {"digest": "abc"},
            "dag_id": DAG_ID,
            "run_id": RUN_ID,
            "msg": "task failed",
            "is_failure_callback": True,
            "context_from_server": DagRunContext(dag_run=_dag_run()),
            **fields,
        }
    )


def _task_request(**fields: Any) -> TaskCallbackRequest:
    ti = core_models.TaskInstance(
        id=uuid.uuid4(),
        task_id="load",
        dag_id=DAG_ID,
        run_id=RUN_ID,
        try_number=2,
        dag_version_id=uuid.uuid4(),
    )
    return TaskCallbackRequest(
        **{
            "filepath": FILE,
            "bundle_name": "testing",
            "bundle_version": "v1",
            "ti": ti,
            "msg": "heartbeat timeout",
            "task_callback_type": CoreState.FAILED,
            "context_from_server": core_models.TIRunContext(
                dag_run=_dag_run(), max_tries=3, variables=[], connections=[], xcom_keys_to_clear=[]
            ),
            **fields,
        }
    )


@pytest.fixture(autouse=True)
def _clear_calls():
    CALLS.clear()


@pytest.fixture
def comms_decoder(monkeypatch):
    decoder = mock.create_autospec(CommsDecoder, instance=True, has_api_errors=False)
    monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", decoder, raising=False)
    return decoder


@pytest.fixture
def runtime(comms_decoder):
    """Stand in for the runtime of the file's coordinator, which succeeds unless a test says otherwise."""
    with (
        fake_coordinator(),
        mock.patch.object(
            FakeCoordinator,
            "execute_callback",
            autospec=True,
            return_value=BaseCoordinator.CallbackResult(0, "success"),
        ) as execute,
    ):
        yield execute


def _started(runtime) -> Any:
    """The callback request the runtime was started with."""
    runtime.assert_called_once()
    return runtime.call_args.kwargs["request"]


class TestDagCallbacks:
    def test_the_runtime_gets_the_request_with_the_run_of_the_scheduler(self, runtime):
        dag = _load({"has_on_failure_callback": True})

        execute_dag_callbacks(dag, _dag_request(), structlog.get_logger())

        request = _started(runtime)
        assert isinstance(request, DagCallbackStartupDetails)
        assert (request.dag_rel_path, request.dag_id, request.run_id) == (FILE, DAG_ID, RUN_ID)
        assert request.bundle_info.model_dump() == {
            "name": "testing",
            "version": "v1",
            "version_data": {"digest": "abc"},
        }
        assert (request.state, request.reason) == (DagRunState.FAILED, "task failed")
        assert (request.dag_run.dag_id, request.dag_run.run_id, request.dag_run.conf) == (
            DAG_ID,
            RUN_ID,
            {"region": "eu"},
        )
        assert request.sentry_integration == ""
        assert runtime.call_args.kwargs["subprocess_logs_to_stdout"] is False

    @pytest.mark.parametrize(
        ("is_failure", "state"),
        [
            pytest.param(True, DagRunState.FAILED, id="failure"),
            pytest.param(False, DagRunState.SUCCESS, id="success"),
            pytest.param(None, DagRunState.SUCCESS, id="no-flag-counts-as-success"),
        ],
    )
    def test_the_request_kind_picks_the_state(self, runtime, is_failure, state):
        dag = _load({"has_on_failure_callback": True, "has_on_success_callback": True})

        execute_dag_callbacks(dag, _dag_request(is_failure_callback=is_failure), structlog.get_logger())

        assert _started(runtime).state == state

    def test_a_request_without_a_run_context_starts_the_runtime_with_no_run(self, runtime):
        dag = _load({"has_on_failure_callback": True})

        execute_dag_callbacks(dag, _dag_request(context_from_server=None), structlog.get_logger())

        assert _started(runtime).dag_run is None

    @pytest.mark.parametrize(
        ("flags", "is_failure"),
        [
            pytest.param({}, True, id="no-failure-callback"),
            pytest.param({"has_on_failure_callback": True}, False, id="no-success-callback"),
        ],
    )
    def test_a_request_for_a_type_the_dag_has_no_callback_of_runs_nothing(
        self, runtime, flags, is_failure, cap_structlog
    ):
        before_execute = mock.create_autospec(lambda: None)

        execute_dag_callbacks(
            _load(flags),
            _dag_request(is_failure_callback=is_failure),
            structlog.get_logger(),
            before_execute=before_execute,
        )

        runtime.assert_not_called()
        before_execute.assert_not_called()
        assert "Callback requested, but dag didn't have any" in cap_structlog

    def test_the_references_of_the_type_run_in_order_after_the_runtime(self, runtime):
        def run_runtime(*args, **kwargs):
            CALLS.append({"name": "runtime"})
            return BaseCoordinator.CallbackResult(0, "success")

        runtime.side_effect = run_runtime
        dag = _load(
            {
                "has_on_failure_callback": True,
                "has_on_success_callback": True,
                "callback_defs": {
                    "on_failure_callback": [_ref(notify, channel="#ops"), _ref(archive)],
                    "on_success_callback": [_ref(page, when=NOW)],
                },
            }
        )

        execute_dag_callbacks(dag, _dag_request(), structlog.get_logger())

        assert [(call["name"], call.get("channel")) for call in CALLS] == [
            ("runtime", None),
            ("notify", "#ops"),
            ("archive", None),
        ]

    def test_a_reference_gets_the_run_and_the_reason_but_no_dag_or_task(self, runtime):
        dag = _load(
            {"has_on_failure_callback": True, "callback_defs": {"on_failure_callback": [_ref(archive)]}}
        )

        execute_dag_callbacks(dag, _dag_request(), structlog.get_logger())

        [call] = CALLS
        context = call["context"]
        assert context["callback"].source == CallbackSource.DAG
        assert (context["reason"], context["run_id"], context["ds"]) == ("task failed", RUN_ID, "2026-12-15")
        assert context["dag_run"].conf == {"region": "eu"}
        assert {"var", "conn", "xcom_pull"} <= context.keys()
        assert not {"dag", "task", "params", "ti"} & context.keys()

    def test_a_reference_of_a_request_without_a_run_gets_the_run_id(self, runtime):
        dag = _load(
            {"has_on_failure_callback": True, "callback_defs": {"on_failure_callback": [_ref(archive)]}}
        )

        execute_dag_callbacks(dag, _dag_request(context_from_server=None), structlog.get_logger())

        [call] = CALLS
        assert (call["context"]["run_id"], call["context"]["reason"]) == (RUN_ID, "task failed")
        assert "dag_run" not in call["context"]

    def test_the_kwargs_of_a_reference_are_decoded(self, runtime):
        when = datetime.datetime(2026, 12, 1, 8, 30, tzinfo=datetime.UTC)
        dag = _load(
            {
                "has_on_failure_callback": True,
                "callback_defs": {"on_failure_callback": [_ref(page, when=when)]},
            }
        )

        execute_dag_callbacks(dag, _dag_request(), structlog.get_logger())

        [call] = CALLS
        assert call["when"] == when

    def test_the_request_is_confirmed_before_the_runtime_starts(self, runtime):
        order: list[str] = []
        runtime.side_effect = lambda *a, **k: (
            order.append("runtime") or BaseCoordinator.CallbackResult(0, "success")
        )
        dag = _load({"has_on_failure_callback": True})

        execute_dag_callbacks(
            dag, _dag_request(), structlog.get_logger(), before_execute=lambda: order.append("confirmed")
        )

        assert order == ["confirmed", "runtime"]

    @pytest.mark.parametrize(
        "outcome",
        [
            pytest.param(
                BaseCoordinator.CallbackResult(1, "failed", "The runtime exited with code 1"), id="exit"
            ),
            pytest.param(CallbackLaunchError("The runtime is too old"), id="launch"),
        ],
    )
    def test_a_failed_runtime_is_logged_and_the_references_still_run(self, runtime, outcome, cap_structlog):
        runtime.side_effect = [outcome] if isinstance(outcome, Exception) else None
        if not isinstance(outcome, Exception):
            runtime.return_value = outcome
        dag = _load(
            {"has_on_failure_callback": True, "callback_defs": {"on_failure_callback": [_ref(archive)]}}
        )

        with mock.patch.object(lang_sdk_callback_runner, "stats", autospec=True) as stats:
            execute_dag_callbacks(dag, _dag_request(), structlog.get_logger(), team_name="eu")

        message = outcome.error if isinstance(outcome, BaseCoordinator.CallbackResult) else str(outcome)
        assert {
            "event": "The runtime failed the callbacks",
            "error": message,
            "log_level": "error",
        } in cap_structlog
        assert [call["name"] for call in CALLS] == ["archive"]
        stats.incr.assert_called_once_with(
            "dag.callback_exceptions", 1, tags={"dag_id": DAG_ID, "team_name": "eu"}
        )

    def test_a_reference_that_raises_does_not_stop_the_next_one(self, runtime, cap_structlog):
        dag = _load(
            {
                "has_on_failure_callback": True,
                "callback_defs": {"on_failure_callback": [_ref(fail), _ref(archive)]},
            }
        )

        with mock.patch.object(lang_sdk_callback_runner, "stats", autospec=True) as stats:
            execute_dag_callbacks(dag, _dag_request(), structlog.get_logger())

        assert [call["name"] for call in CALLS] == ["fail", "archive"]
        assert any(e["event"] == "A Python callback reference failed" for e in cap_structlog.entries)
        stats.incr.assert_called_once_with("dag.callback_exceptions", 1, tags={"dag_id": DAG_ID})

    def test_a_file_no_coordinator_claims_is_a_failed_runtime(self, comms_decoder, cap_structlog):
        dag = _load({"has_on_failure_callback": True})

        with mock.patch.object(lang_sdk_callback_runner, "stats", autospec=True):
            execute_dag_callbacks(dag, _dag_request(), structlog.get_logger())

        [failure] = [e for e in cap_structlog.entries if e["event"] == "The runtime failed the callbacks"]
        assert failure["error"] == f"No coordinator Dag importer claims /dags/{FILE}"


class TestTaskCallbacks:
    @staticmethod
    def _dag(**task_fields: Any):
        return _load(**task_fields)

    @pytest.mark.parametrize(
        ("callback_type", "state", "task_type"),
        [
            pytest.param(CoreState.FAILED, TaskInstanceState.FAILED, "on_failure_callback", id="failed"),
            pytest.param(
                None, TaskInstanceState.FAILED, "on_failure_callback", id="no-type-counts-as-failed"
            ),
            pytest.param(
                CoreState.UP_FOR_RETRY, TaskInstanceState.UP_FOR_RETRY, "on_retry_callback", id="up-for-retry"
            ),
        ],
    )
    def test_the_runtime_gets_the_task_the_state_and_the_error(
        self, runtime, callback_type, state, task_type
    ):
        dag = self._dag(**{f"has_{task_type}": True})

        execute_task_callbacks(
            dag,
            dag.get_task("load"),
            _task_request(task_callback_type=callback_type),
            structlog.get_logger(),
        )

        request = _started(runtime)
        assert isinstance(request, TaskCallbackStartupDetails)
        assert (request.dag_rel_path, request.dag_id, request.run_id) == (FILE, DAG_ID, RUN_ID)
        assert (request.ti.task_id, request.ti.try_number) == ("load", 2)
        assert (request.state, request.error) == (state, "heartbeat timeout")
        assert (request.ti_context.dag_run.run_id, request.ti_context.max_tries) == (RUN_ID, 3)
        assert request.bundle_info.model_dump() == {"name": "testing", "version": "v1", "version_data": None}

    def test_a_request_without_a_run_context_has_none(self, runtime):
        dag = self._dag(has_on_failure_callback=True)

        execute_task_callbacks(
            dag, dag.get_task("load"), _task_request(context_from_server=None), structlog.get_logger()
        )

        assert _started(runtime).ti_context is None

    @pytest.mark.parametrize(
        "callback_type", [CoreState.FAILED, CoreState.UP_FOR_RETRY], ids=["failed", "up-for-retry"]
    )
    def test_a_task_without_a_callback_of_the_type_runs_nothing(self, runtime, callback_type):
        other = "has_on_retry_callback" if callback_type == CoreState.FAILED else "has_on_failure_callback"
        dag = self._dag(**{other: True})
        before_execute = mock.create_autospec(lambda: None)

        execute_task_callbacks(
            dag,
            dag.get_task("load"),
            _task_request(task_callback_type=callback_type),
            structlog.get_logger(),
            before_execute=before_execute,
        )

        runtime.assert_not_called()
        before_execute.assert_not_called()

    @pytest.mark.parametrize(
        ("callback_type", "expected"),
        [(CoreState.FAILED, "archive"), (CoreState.UP_FOR_RETRY, "notify")],
        ids=["failed", "up-for-retry"],
    )
    def test_the_references_of_the_tasks_callback_type_run(self, runtime, callback_type, expected):
        dag = self._dag(
            has_on_failure_callback=True,
            has_on_retry_callback=True,
            callback_defs={
                "on_failure_callback": [_ref(archive)],
                "on_retry_callback": [_ref(notify, channel="#retries")],
            },
        )

        execute_task_callbacks(
            dag,
            dag.get_task("load"),
            _task_request(task_callback_type=callback_type),
            structlog.get_logger(),
        )

        assert [call["name"] for call in CALLS] == [expected]

    def test_a_reference_gets_the_task_instance_and_the_error_but_no_dag_or_task(self, runtime):
        dag = self._dag(has_on_failure_callback=True, callback_defs={"on_failure_callback": [_ref(archive)]})

        execute_task_callbacks(dag, dag.get_task("load"), _task_request(), structlog.get_logger())

        [call] = CALLS
        context = call["context"]
        assert context["callback"].source == CallbackSource.TASK
        assert (context["ti"].task_id, context["ti"].try_number) == ("load", 2)
        assert context["task_instance"] is context["ti"]
        assert str(context["exception"]) == "heartbeat timeout"
        assert context["dag_run"].run_id == RUN_ID
        assert not {"dag", "task", "params"} & context.keys()

    def test_a_reference_of_a_request_without_an_error_gets_no_exception(self, runtime):
        dag = self._dag(has_on_failure_callback=True, callback_defs={"on_failure_callback": [_ref(archive)]})

        execute_task_callbacks(
            dag,
            dag.get_task("load"),
            _task_request(msg=None, context_from_server=None),
            structlog.get_logger(),
        )

        [call] = CALLS
        assert call["context"]["exception"] is None
        assert call["context"]["run_id"] == RUN_ID

    def test_the_request_is_confirmed_before_the_runtime_starts(self, runtime):
        order: list[str] = []
        runtime.side_effect = lambda *a, **k: (
            order.append("runtime") or BaseCoordinator.CallbackResult(0, "success")
        )
        dag = self._dag(has_on_failure_callback=True)

        execute_task_callbacks(
            dag,
            dag.get_task("load"),
            _task_request(),
            structlog.get_logger(),
            before_execute=lambda: order.append("confirmed"),
        )

        assert order == ["confirmed", "runtime"]


class TestRuntimeClient:
    """What the runtime reads goes through the Dag processor, which answers from its own client."""

    @pytest.fixture
    def client(self, runtime):
        dag = _load({"has_on_failure_callback": True})
        execute_dag_callbacks(dag, _dag_request(), structlog.get_logger())
        return runtime.call_args.kwargs["client"]

    def test_a_connection_is_read_through_the_dag_processor(self, client, comms_decoder):
        comms_decoder.send.return_value = mock.sentinel.answer

        assert client.connections.get("warehouse") is mock.sentinel.answer
        comms_decoder.send.assert_called_once_with(comms.GetConnection(conn_id="warehouse"))

    def test_a_variable_and_its_keys_are_read_through_the_dag_processor(self, client, comms_decoder):
        client.variables.get("owner")
        client.variables.keys(prefix="o", limit=10, offset=5)

        assert comms_decoder.send.call_args_list == [
            mock.call(comms.GetVariable(key="owner")),
            mock.call(comms.GetVariableKeys(prefix="o", limit=10, offset=5)),
        ]

    def test_an_xcom_is_read_through_the_dag_processor(self, client, comms_decoder):
        client.xcoms.get(
            DAG_ID,
            RUN_ID,
            "load",
            "return_value",
            3,
            True,
            previous_iteration=False,
            region_id=None,
            region_index=None,
        )

        comms_decoder.send.assert_called_once_with(
            comms.GetXCom(
                dag_id=DAG_ID,
                run_id=RUN_ID,
                task_id="load",
                key="return_value",
                map_index=3,
                include_prior_dates=True,
            )
        )

    def test_an_error_of_the_dag_processor_is_the_answer_of_the_runtime(self, client, comms_decoder):
        error = ErrorResponse(error=ErrorType.VARIABLE_NOT_FOUND, detail={"key": "owner"})
        comms_decoder.send.side_effect = AirflowRuntimeError(error)

        assert client.variables.get("owner") is error

    def test_the_run_of_the_request_is_the_only_run_that_is_served(self, client):
        assert client.dag_runs.get_detail(DAG_ID, RUN_ID).run_id == RUN_ID
        with pytest.raises(LookupError, match=f"not {DAG_ID}/other"):
            client.dag_runs.get_detail(DAG_ID, "other")

    def test_a_request_without_a_run_serves_none(self, runtime):
        execute_dag_callbacks(
            _load({"has_on_failure_callback": True}),
            _dag_request(context_from_server=None),
            structlog.get_logger(),
        )

        with pytest.raises(LookupError):
            runtime.call_args.kwargs["client"].dag_runs.get_detail(DAG_ID, RUN_ID)

    def test_a_call_the_dag_processor_does_not_serve_is_not_there(self, client):
        assert not hasattr(client, "task_instances")


def test_an_email_request_for_a_lang_sdk_task_is_skipped(runtime, cap_structlog):
    dag = _load()
    bag = mock.create_autospec(DagBag, instance=True, dags={DAG_ID: dag})
    task_request = _task_request()
    request = EmailRequest(
        filepath=FILE,
        bundle_name="testing",
        bundle_version="v1",
        ti=task_request.ti,
        context_from_server=task_request.context_from_server,
    )

    _execute_email_callbacks(bag, request, structlog.get_logger())

    runtime.assert_not_called()
    assert any(
        e["event"] == "A task of a native Lang-SDK Dag has no email, so its email request is skipped"
        for e in cap_structlog.entries
    )


# Connects as a runtime does. It answers a parse request with the result in its config. For a callback
# it records the request, asks for a Variable and records the answer.
_RUNTIME_SCRIPT = """
import json, socket, sys
import msgspec

config = json.loads(sys.argv[1])


def connect(flag):
    address = next(a for a in sys.argv if a.startswith(flag)).split("=", 1)[1]
    host, _, port = address.rpartition(":")
    return socket.create_connection((host, int(port)))


comm = connect("--comm=")
logs = connect("--logs=")


def read_frame():
    header = b""
    while len(header) < 4:
        header += comm.recv(4 - len(header))
    body = b""
    while len(body) < int.from_bytes(header, "big"):
        body += comm.recv(int.from_bytes(header, "big") - len(body))
    return msgspec.msgpack.decode(body)


def send(body):
    payload = msgspec.msgpack.encode([1, body])
    comm.sendall(len(payload).to_bytes(4, "big") + payload)


request = read_frame()
if request[1]["type"] == "DagFileParseRequest":
    send(config["parse_result"])
else:
    send({"type": "GetVariable", "key": "owner"})
    answer = read_frame()
    with open(config["record"], "wb") as record:
        record.write(msgspec.msgpack.encode({"startup": request, "answer": answer}))
"""


def mark_reference(context, channel):
    """A Python reference that a forked child runs, so it records in a file."""
    with open(os.environ["CALLBACK_MARKS"], "a") as marks:
        marks.write(json.dumps({"channel": channel, "source": str(context["callback"].source)}) + "\n")


def _write_runtime_file(tmp_path: Path, record: Path, parse_result: dict[str, Any] | None = None) -> Path:
    config = {"record": os.fspath(record), "parse_result": parse_result}
    return write_native_file(
        tmp_path / FILE,
        argv=[sys.executable, "-c", _RUNTIME_SCRIPT, json.dumps(config)],
        schema_version="2027-02-28",
    )


@contextlib.contextmanager
def _bundle_of(tmp_path: Path):
    bundle = mock.MagicMock(spec=BaseDagBundle, path=tmp_path, version="v1")
    bundle.name = "testing"
    with (
        fake_coordinator(),
        mock.patch(
            "airflow.sdk.coordinators._subprocess._resolve_bundle", autospec=True, return_value=bundle
        ),
        mock.patch("airflow.sdk.coordinators._subprocess.BundleVersionLock", autospec=True),
    ):
        yield


class TestWithARuntime:
    """A callback request through a real coordinator to a runtime process."""

    def test_a_request_reaches_the_runtime_and_its_read_is_answered_by_the_dag_processor(
        self, tmp_path, comms_decoder
    ):
        record = tmp_path / "record.msgpack"
        comms_decoder.send.return_value = comms.VariableResult(key="owner", value="data-team")
        native = _write_runtime_file(tmp_path, record)
        dag = _load({"has_on_failure_callback": True})
        dag.fileloc = os.fspath(native)

        with _bundle_of(tmp_path):
            execute_dag_callbacks(dag, _dag_request(), structlog.get_logger())

        recorded = msgspec.msgpack.decode(record.read_bytes())
        assert TypeAdapter(comms.ToTask).validate_python(recorded["startup"][1]).dag_id == DAG_ID
        assert (recorded["answer"][1]["type"], recorded["answer"][1]["value"]) == (
            "VariableResult",
            "data-team",
        )
        # The value is then masked in the Dag processor too.
        assert comms_decoder.send.call_args_list == [
            mock.call(comms.GetVariable(key="owner")),
            mock.call(comms.MaskSecret(value="data-team", name="owner")),
        ]


class TestRealChild:
    """The Dag processor's own child: it parses the file with the runtime, then runs the callbacks."""

    @pytest.mark.parametrize(
        ("request_", "startup", "channel"),
        [
            pytest.param(_dag_request(filepath=FILE), "DagCallbackStartupDetails", "#dag", id="dag"),
            pytest.param(_task_request(filepath=FILE), "TaskCallbackStartupDetails", "#task", id="task"),
        ],
    )
    def test_the_runtime_parses_the_file_and_then_runs_the_callbacks(
        self, tmp_path, monkeypatch, request_, startup, channel
    ):
        record = tmp_path / "record.msgpack"
        marks = tmp_path / "marks.jsonl"
        monkeypatch.setenv("CALLBACK_MARKS", os.fspath(marks))

        def raw(channel: str) -> dict[str, Any]:
            return {
                "kind": "python_sync",
                "path": f"{__name__}.mark_reference",
                "kwargs": {"channel": channel},
                "executor": None,
                "queue": None,
            }

        data = _serialize_dag(
            {"has_on_failure_callback": True, "callback_defs": {"on_failure_callback": [raw("#dag")]}},
            has_on_failure_callback=True,
            callback_defs={"on_failure_callback": [raw("#task")]},
        )
        data["dag"]["fileloc"] = os.fspath(tmp_path / FILE)
        parse_result = DagFileParsingResult(
            fileloc=os.fspath(tmp_path / FILE), serialized_dags=[LazyDeserializedDAG(data=data)]
        ).model_dump(mode="json")
        _write_runtime_file(tmp_path, record, parse_result)
        client = mock.create_autospec(Client, instance=True)
        client.variables = mock.create_autospec(VariableOperations, instance=True)
        client.variables.get.return_value = VariableResponse(key="owner", value="data-team")

        with _bundle_of(tmp_path), selectors.DefaultSelector() as selector:
            process = DagFileProcessorProcess.start(
                id=uuid.uuid4(),
                path=os.fspath(tmp_path / FILE),
                bundle_path=tmp_path,
                bundle_name="testing",
                dag_file_rel_path=FILE,
                callbacks=[request_],
                client=client,
                logger=structlog.get_logger(),
                selector=selector,
            )
            deadline = time.monotonic() + 60
            while not process.is_ready:
                assert time.monotonic() < deadline, "the child did not finish"
                process._service_subprocess(max_wait_time=0.1)
            exit_code = process._exit_code
            process.close()

        assert exit_code == 0
        recorded = msgspec.msgpack.decode(record.read_bytes())
        assert recorded["startup"][1]["type"] == startup
        assert recorded["answer"][1]["value"] == "data-team"
        assert [json.loads(line) for line in marks.read_text().splitlines()] == [
            {"channel": channel, "source": startup.removesuffix("CallbackStartupDetails").lower()}
        ]


class TestParseChild:
    """A child that gets a callback request for a file a runtime parses runs it through the runtime's Dag."""

    @pytest.fixture(autouse=True)
    def _restore_what_a_bundle_dag_bag_leaves(self):
        """A bag leaves the bundle on ``sys.path`` and in the environment."""
        with mock.patch.dict(os.environ), mock.patch.object(sys, "path", sys.path[:]):
            yield

    @staticmethod
    def _make_request(tmp_path: Path, requests, *, file: str = FILE, require_ack: bool = False):
        return DagFileParseRequest(
            file=os.fspath(tmp_path / file),
            bundle_path=tmp_path,
            bundle_name="testing",
            callbacks_require_ack=require_ack,
            callback_requests=requests,
        )

    @pytest.fixture
    def parsed(self, tmp_path):
        """Make the runtime parse the file into a Dag with the callbacks of a Lang SDK Dag."""
        write_native_file(tmp_path / FILE)
        data = _serialize_dag(
            {
                "has_on_failure_callback": True,
                "callback_defs": {"on_failure_callback": [_ref(archive)]},
            },
            has_on_failure_callback=True,
            callback_defs={"on_failure_callback": [_ref(notify, channel="#ops")]},
        )
        data["dag"]["fileloc"] = os.fspath(tmp_path / FILE)

        def run(*, path, bundle_path, bundle_name, dag_file_rel_path, logger):
            return DagFileParsingResult(
                fileloc=os.fspath(path), serialized_dags=[LazyDeserializedDAG(data=data)]
            )

        with mock.patch(
            "airflow.dag_processing.lang_sdk_processor.LangSDKDagFileProcessorProcess.run",
            autospec=True,
            side_effect=run,
        ):
            yield

    @pytest.mark.usefixtures("parsed")
    def test_the_dag_of_the_runtime_runs_the_callbacks(self, runtime, tmp_path):
        assert _parse_file(self._make_request(tmp_path, [_dag_request()]), structlog.get_logger()) is None

        assert _started(runtime).dag_id == DAG_ID
        assert [call["name"] for call in CALLS] == ["archive"]

    @pytest.mark.usefixtures("parsed")
    def test_a_task_request_runs_the_callbacks_of_its_task(self, runtime, tmp_path):
        assert _parse_file(self._make_request(tmp_path, [_task_request()]), structlog.get_logger()) is None

        assert _started(runtime).ti.task_id == "load"
        assert [(call["name"], call["channel"]) for call in CALLS] == [("notify", "#ops")]

    @pytest.mark.usefixtures("parsed")
    def test_the_request_is_acknowledged_before_it_runs(self, runtime, tmp_path, comms_decoder):
        comms_decoder.send.return_value = comms.OKResponse(ok=True)
        comms_decoder.has_pending_requests = False

        _parse_file(self._make_request(tmp_path, [_dag_request()], require_ack=True), structlog.get_logger())

        comms_decoder.send.assert_called_once_with(DagCallbacksStarted(request_index=0))
        runtime.assert_called_once()

    @pytest.mark.usefixtures("parsed")
    def test_a_refused_acknowledgment_runs_nothing(self, runtime, tmp_path, comms_decoder):
        comms_decoder.send.return_value = comms.OKResponse(ok=False)
        comms_decoder.has_pending_requests = False

        with pytest.raises(SystemExit) as exit_info:
            _parse_file(
                self._make_request(tmp_path, [_dag_request()], require_ack=True), structlog.get_logger()
            )

        assert exit_info.value.code == os.EX_TEMPFAIL
        runtime.assert_not_called()
        assert not CALLS

    @pytest.mark.usefixtures("parsed")
    def test_a_dag_the_file_no_longer_has_runs_nothing(self, runtime, tmp_path):
        _parse_file(self._make_request(tmp_path, [_dag_request(dag_id="removed")]), structlog.get_logger())

        runtime.assert_not_called()
        assert not CALLS

    @pytest.mark.parametrize(
        ("file", "requests", "parses_with_the_runtime"),
        [
            pytest.param(FILE, [_dag_request()], True, id="callback-for-a-runtime-file"),
            pytest.param(FILE, [], False, id="parse-of-a-runtime-file"),
            pytest.param("dag.py", [_dag_request(filepath="dag.py")], False, id="callback-for-a-python-file"),
        ],
    )
    def test_only_callbacks_for_a_runtime_file_load_its_dag_from_the_runtime(
        self, runtime, tmp_path, file, requests, parses_with_the_runtime
    ):
        with mock.patch("airflow.dag_processing.processor.BundleDagBag", autospec=True) as bag:
            _load_dag_bag(self._make_request(tmp_path, requests, file=file))

        assert bag.call_args.kwargs["parse_lang_sdk_files"] is parses_with_the_runtime
