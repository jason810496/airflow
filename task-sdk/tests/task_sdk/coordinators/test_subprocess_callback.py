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
"""Tests for ``BaseCoordinator.execute_callback`` and the subprocess host that runs it."""

from __future__ import annotations

import json
import pathlib
import signal
import sys
import uuid
from typing import Any
from unittest.mock import MagicMock, patch

import attrs
import msgspec
import pytest
import structlog
from pydantic import TypeAdapter

from airflow.dag_processing.bundles.base import BaseDagBundle
from airflow.sdk import timezone
from airflow.sdk.api.client import CallbackOperations, Client, DagRunOperations, VariableOperations
from airflow.sdk.api.datamodels._generated import (
    BundleInfo,
    CallbackTerminalState,
    DagRun,
    DagRunState,
    DagRunType,
    TaskInstance,
    TaskInstanceState,
    VariableResponse,
)
from airflow.sdk.coordinators._callback_host import _PopenCallbackSubprocess
from airflow.sdk.execution_time.callback_supervisor import supervise_lang_sdk_callback
from airflow.sdk.execution_time.comms import (
    DagCallbackStartupDetails,
    DeadlineCallbackStartupDetails,
    DeadlineInfo,
    TaskCallbackStartupDetails,
    ToTask,
)
from airflow.sdk.execution_time.coordinator import (
    BaseCoordinator,
    CallbackLaunchError,
    CoordinatorManager,
    TaskLaunchError,
)

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

from airflow.sdk.coordinators._subprocess import SubprocessCoordinator

NOW = timezone.parse("2026-12-15T10:00:00Z")
SCHEMA_VERSION = "2027-02-28"

# Connects like a language SDK runtime, records the first frame it gets, sends the requests in its
# config and records what it is answered, then exits with the configured code. With "hang" it waits
# for the supervisor to stop it.
_FAKE_RUNTIME = """
import json
import socket
import sys

import msgspec

config = json.loads(sys.argv[1])


def connect(flag):
    host, _, port = next(arg for arg in sys.argv if arg.startswith(flag)).split("=", 1)[1].rpartition(":")
    return socket.create_connection((host, int(port)))


def read_frame(sock):
    header = b""
    while len(header) < 4:
        header += sock.recv(4 - len(header))
    size = int.from_bytes(header, "big")
    body = b""
    while len(body) < size:
        body += sock.recv(size - len(body))
    return msgspec.msgpack.decode(body)


comm = connect("--comm=")
logs = connect("--logs=")
if config.get("hang"):
    comm.settimeout(30)
    comm.recv(1)
record = {"startup": read_frame(comm), "answers": []}
for number, body in enumerate(config["requests"], start=1):
    payload = msgspec.msgpack.encode([number, body])
    comm.sendall(len(payload).to_bytes(4, "big") + payload)
    record["answers"].append(read_frame(comm))
with open(config["record"], "wb") as record_file:
    record_file.write(msgspec.msgpack.encode(record))
sys.exit(config["exit_code"])
"""


def _base(dag_rel_path: str = "reports.native") -> dict[str, Any]:
    return {
        "dag_rel_path": dag_rel_path,
        "bundle_info": BundleInfo(name="dags", version="v9"),
        "start_date": NOW,
        "dag_id": "daily_report",
        "run_id": "manual__2026-12-15",
        "sentry_integration": "",
    }


def _dag_run(state: DagRunState = DagRunState.FAILED) -> DagRun:
    return DagRun(
        dag_id="daily_report",
        run_id="manual__2026-12-15",
        logical_date=NOW,
        data_interval_start=NOW,
        data_interval_end=NOW,
        run_after=NOW,
        start_date=NOW,
        end_date=None,
        run_type=DagRunType.MANUAL,
        state=state,
        consumed_asset_events=[],
        partition_key=None,
    )


def _task_callback(**overrides) -> TaskCallbackStartupDetails:
    ti = TaskInstance(
        id=uuid.uuid4(),
        task_id="load",
        dag_id="daily_report",
        run_id="manual__2026-12-15",
        try_number=1,
        dag_version_id=uuid.uuid4(),
    )
    return TaskCallbackStartupDetails(
        **{**_base(), "ti": ti, "state": TaskInstanceState.FAILED, "error": "heartbeat timeout", **overrides}
    )


def _dag_callback(**overrides) -> DagCallbackStartupDetails:
    return DagCallbackStartupDetails(
        **{
            **_base(),
            "dag_run": _dag_run(),
            "state": DagRunState.FAILED,
            "reason": "task failed",
            **overrides,
        }
    )


def _deadline_callback(**overrides) -> DeadlineCallbackStartupDetails:
    return DeadlineCallbackStartupDetails(
        **{
            **_base(),
            "dag_run": _dag_run(DagRunState.RUNNING),
            "path": "example.com/reports.Escalate",
            "deadline": DeadlineInfo(id=uuid.uuid4(), deadline_time=NOW),
            **overrides,
        }
    )


@attrs.define(kw_only=True)
class _RuntimeCoordinator(SubprocessCoordinator):
    """Runs the fake runtime for a native Dag file, recording what its command builder is given."""

    config: dict[str, Any]
    schema_version: str | None = SCHEMA_VERSION
    recorded: list[tuple[pathlib.Path, tuple[pathlib.Path, ...]]] = attrs.field(init=False, factory=list)

    def _build_parse_dag_command(self, *, path: pathlib.Path) -> tuple[list[str], str | None]:
        self.recorded.append((path, self._get_scan_roots()))
        return [sys.executable, "-c", _FAKE_RUNTIME, json.dumps(self.config)], self.schema_version


@pytest.fixture
def bundle(tmp_path):
    """The Dag bundle every request resolves to, with the mocks that stand in for the bundle machinery."""
    (tmp_path / "reports.native").write_text("")
    bundle = MagicMock(spec=BaseDagBundle, path=tmp_path, version="v9")
    bundle.name = "dags"
    with (
        patch(
            "airflow.sdk.coordinators._subprocess._resolve_bundle", autospec=True, return_value=bundle
        ) as bundle.resolve,
        patch("airflow.sdk.coordinators._subprocess.BundleVersionLock", autospec=True) as bundle.lock,
        patch.object(
            SubprocessCoordinator, "_is_native_dag_file", autospec=True, return_value=True
        ) as bundle.is_native,
    ):
        yield bundle


@pytest.fixture
def record_path(tmp_path) -> pathlib.Path:
    return tmp_path / "record.msgpack"


@pytest.fixture
def make_coordinator(record_path):
    def make(*, exit_code: int = 0, requests: list[dict] | None = None, **kwargs):
        config = {"record": str(record_path), "exit_code": exit_code, "requests": requests or []}
        return _RuntimeCoordinator(config=config, **kwargs)

    return make


@pytest.fixture
def client():
    mock_client = MagicMock(spec=Client)
    mock_client.variables = MagicMock(spec=VariableOperations)
    mock_client.variables.get.return_value = VariableResponse(key="report_owner", value="data-team")
    mock_client.dag_runs = MagicMock(spec=DagRunOperations)
    mock_client.dag_runs.get_detail.return_value = _dag_run(DagRunState.RUNNING)
    return mock_client


def _run(coordinator, callback_request, client):
    return coordinator.execute_callback(
        request=callback_request, client=client, subprocess_logs_to_stdout=False
    )


def _read(record_path: pathlib.Path) -> dict[str, Any]:
    return msgspec.msgpack.decode(record_path.read_bytes())


@pytest.mark.usefixtures("bundle")
class TestExecuteCallback:
    @pytest.mark.parametrize(
        "callback_request",
        [
            pytest.param(_task_callback(), id="task"),
            pytest.param(_task_callback(state=TaskInstanceState.UP_FOR_RETRY, error=None), id="retry"),
            pytest.param(_dag_callback(), id="dag"),
            pytest.param(
                _dag_callback(dag_run=None, state=DagRunState.SUCCESS, reason=None), id="no-dag-run"
            ),
            pytest.param(_deadline_callback(), id="deadline"),
        ],
    )
    def test_sends_the_request_as_the_first_message(
        self, make_coordinator, record_path, client, callback_request
    ):
        _run(make_coordinator(), callback_request, client)

        request_id, body, error = _read(record_path)["startup"]
        assert (request_id, error) == (0, None)
        assert TypeAdapter(ToTask).validate_python(body) == callback_request

    def test_returns_success_when_the_runtime_exits_with_zero(self, make_coordinator, client):
        result = _run(make_coordinator(exit_code=0), _dag_callback(), client)

        assert result == BaseCoordinator.CallbackResult(0, "success", None)

    def test_returns_failed_when_the_runtime_exits_with_a_non_zero_code(self, make_coordinator, client):
        result = _run(make_coordinator(exit_code=3), _dag_callback(), client)

        assert result == BaseCoordinator.CallbackResult(3, "failed", "The runtime exited with code 3")

    def test_runs_the_dag_file_of_the_request_under_the_bundle_root(
        self, bundle, make_coordinator, client, tmp_path
    ):
        coordinator = make_coordinator()

        _run(coordinator, _dag_callback(), client)

        assert coordinator.recorded == [(tmp_path / "reports.native", (tmp_path,))]
        assert coordinator._active_scan_roots is None

    def test_holds_the_bundle_version_while_the_runtime_runs(self, bundle, make_coordinator, client):
        _run(make_coordinator(), _dag_callback(), client)

        bundle.lock.assert_called_once_with(bundle_name="dags", bundle_version="v9")
        bundle.lock.return_value.__enter__.assert_called_once()
        bundle.lock.return_value.__exit__.assert_called_once()

    def test_serves_the_calls_the_callback_supervisor_serves(self, make_coordinator, record_path, client):
        coordinator = make_coordinator(
            requests=[
                {"type": "GetVariable", "key": "report_owner"},
                {"type": "GetDagRun", "dag_id": "daily_report", "run_id": "manual__2026-12-15"},
            ]
        )

        _run(coordinator, _dag_callback(), client)

        client.variables.get.assert_called_once_with("report_owner")
        client.dag_runs.get_detail.assert_called_once_with("daily_report", "manual__2026-12-15")
        variable, dag_run = _read(record_path)["answers"]
        assert (variable[0], dag_run[0]) == (1, 2)
        assert (variable[1]["type"], variable[1]["value"], variable[2]) == (
            "VariableResult",
            "data-team",
            None,
        )
        assert (dag_run[1]["type"], dag_run[1]["state"], dag_run[2]) == ("DagRunResult", "running", None)

    @pytest.mark.parametrize(
        "task_scoped_request",
        [
            pytest.param(
                {
                    "type": "SetXCom",
                    "key": "return_value",
                    "value": 1,
                    "dag_id": "daily_report",
                    "run_id": "manual__2026-12-15",
                    "task_id": "load",
                },
                id="xcom-write",
            ),
            pytest.param(
                {"type": "PutVariable", "key": "report_owner", "value": "me", "description": None},
                id="variable-write",
            ),
            pytest.param(
                {"type": "GetTaskStateStore", "ti_id": str(uuid.uuid4()), "key": "cursor"},
                id="task-state-store",
            ),
        ],
    )
    def test_rejects_the_task_scoped_calls(self, make_coordinator, record_path, client, task_scoped_request):
        coordinator = make_coordinator(requests=[task_scoped_request])

        result = _run(coordinator, _dag_callback(), client)

        assert result.final_state == "success"
        request_id, body, error = _read(record_path)["answers"][0]
        assert (request_id, body) == (1, None)
        assert error["error"] == "API_SERVER_ERROR"
        assert error["detail"] == {"status_code": 400, "message": "Unhandled request"}
        assert client.mock_calls == []

    @conf_vars({("callbacks", "callback_execution_timeout"): "1"})
    @patch("airflow.sdk.execution_time.callback_supervisor.MIN_HEARTBEAT_INTERVAL", 0.1)
    def test_stops_a_runtime_that_runs_past_the_callback_execution_timeout(self, make_coordinator, client):
        coordinator = make_coordinator()
        coordinator.config["hang"] = True

        result = _run(coordinator, _dag_callback(), client)

        assert result == BaseCoordinator.CallbackResult(
            -signal.SIGTERM, "failed", f"The runtime exited with code {-signal.SIGTERM}"
        )

    def test_fails_when_the_runtime_exits_before_it_connects(self, make_coordinator, client):
        class _Exiting(_RuntimeCoordinator):
            def _build_parse_dag_command(self, *, path):
                return [sys.executable, "-c", "import sys; sys.exit(3)"], SCHEMA_VERSION

        with pytest.raises(CallbackLaunchError, match="^The runtime exited with 3 before connecting$"):
            _run(_Exiting(config={}), _dag_callback(), client)

    def test_logs_to_the_given_logger(self, make_coordinator, client):
        logger = structlog.get_logger(logger_name="test").bind()

        with patch.object(_PopenCallbackSubprocess, "start", autospec=True) as mock_start:
            mock_start.return_value.wait.return_value = 0
            make_coordinator().execute_callback(
                request=_dag_callback(), client=client, logger=logger, subprocess_logs_to_stdout=True
            )

        assert mock_start.call_args.kwargs["logger"] is logger
        assert mock_start.call_args.kwargs["subprocess_logs_to_stdout"] is True

    def test_builds_the_command_with_the_callback_hook(self, bundle, make_coordinator, client, tmp_path):
        class _OwnCommand(_RuntimeCoordinator):
            def _build_callback_command(self, *, path):
                self.recorded.append((path, ()))
                return [sys.executable, "-c", _FAKE_RUNTIME, json.dumps(self.config)], SCHEMA_VERSION

        config = make_coordinator().config
        coordinator = _OwnCommand(config=config)

        result = _run(coordinator, _dag_callback(), client)

        assert result.final_state == "success"
        assert coordinator.recorded == [(tmp_path / "reports.native", ())]

    def test_does_not_read_the_schema_version_of_a_runtime_that_declares_none(self, make_coordinator, client):
        result = _run(make_coordinator(schema_version=None), _dag_callback(), client)

        assert result.final_state == "success"


class TestExecuteCallbackLaunchErrors:
    @pytest.fixture(autouse=True)
    def _never_start(self, bundle):
        with patch.object(_PopenCallbackSubprocess, "start", autospec=True) as mock_start:
            self.mock_start = mock_start
            yield

    @pytest.mark.parametrize(
        ("schema_version", "message"),
        [
            pytest.param(
                "2026-12-01",
                "supervisor schema version '2026-12-01', which cannot run callbacks. "
                "It needs version 2027-02-28 or later; upgrade its SDK",
                id="too-old",
            ),
            pytest.param(
                "1999-01-01",
                "supervisor schema version '1999-01-01', which this worker's Task SDK does not support.",
                id="unknown",
            ),
        ],
    )
    def test_fails_for_a_runtime_that_cannot_run_callbacks(
        self, make_coordinator, client, schema_version, message
    ):
        with pytest.raises(CallbackLaunchError, match="^The runtime uses ") as raised:
            _run(make_coordinator(schema_version=schema_version), _dag_callback(), client)

        assert message in str(raised.value)
        self.mock_start.assert_not_called()

    def test_fails_for_a_file_that_is_not_a_native_dag_file(self, bundle, make_coordinator, client):
        bundle.is_native.return_value = False

        with pytest.raises(CallbackLaunchError) as raised:
            _run(make_coordinator(), _dag_callback(dag_rel_path="dag.py"), client)

        assert bundle.is_native.call_args.args[1:] == ("dag.py", "dags")
        assert str(raised.value) == "'dag.py' is not a native Dag file, so no runtime runs its callbacks"
        self.mock_start.assert_not_called()

    def test_fails_for_a_file_that_is_not_in_the_bundle(self, make_coordinator, client):
        with pytest.raises(CallbackLaunchError) as raised:
            _run(make_coordinator(), _dag_callback(dag_rel_path="sub/gone.native"), client)

        assert str(raised.value) == (
            "Dag file 'sub/gone.native' is not a file in Dag bundle 'dags' at version 'v9'"
        )
        self.mock_start.assert_not_called()

    def test_fails_when_the_bundle_cannot_be_read(self, bundle, make_coordinator, client):
        bundle.resolve.side_effect = TaskLaunchError("Dag bundle 'dags' cannot be read: denied")

        with pytest.raises(CallbackLaunchError, match="^Dag bundle 'dags' cannot be read: denied$"):
            _run(make_coordinator(), _dag_callback(), client)

        self.mock_start.assert_not_called()

    def test_turns_a_launch_failure_into_a_callback_launch_error(self, make_coordinator, client):
        launch_error = TaskLaunchError("The runtime exited with 3 before connecting")
        self.mock_start.side_effect = launch_error

        with pytest.raises(
            CallbackLaunchError, match="^The runtime exited with 3 before connecting$"
        ) as raised:
            _run(make_coordinator(), _dag_callback(), client)

        assert raised.value.__cause__ is launch_error


@pytest.mark.usefixtures("bundle")
class TestSuperviseLangSdkCallbackInRuntime:
    """The worker path of a deadline alert, from the callback workload to a real runtime process."""

    CALLBACK_ID = "01890a5d-ac70-7a5b-b7d5-0dd5b1c7be47"

    @pytest.fixture
    def callback_client(self, client):
        client.callbacks = MagicMock(spec=CallbackOperations)
        return client

    @pytest.fixture(autouse=True)
    def _route_queue_to(self, make_coordinator):
        self.routed: list[SubprocessCoordinator] = []
        manager = MagicMock(spec=CoordinatorManager)
        manager.for_queue.side_effect = lambda queue: self.routed.pop(0)
        with (
            patch(
                "airflow.sdk.execution_time.coordinator.get_coordinator_manager",
                autospec=True,
                return_value=manager,
            ),
            patch("airflow.sdk.execution_time.callback_supervisor._make_process_nondumpable", autospec=True),
        ):
            self.manager = manager
            yield

    def _supervise(self, client):
        return supervise_lang_sdk_callback(
            id=self.CALLBACK_ID,
            path="example.com/reports.Escalate",
            queue="ts",
            dag_id="daily_report",
            run_id="manual__2026-12-15",
            deadline_id="0190a5d1-0000-7000-8000-000000000001",
            deadline_time="2026-12-15T10:00:00+00:00",
            dag_rel_path=pathlib.Path("reports.native"),
            bundle_info=BundleInfo(name="dags", version="v9"),
            client=client,
        )

    def test_the_runtime_gets_the_deadline_and_the_callback_is_reported_as_succeeded(
        self, make_coordinator, record_path, callback_client
    ):
        self.routed.append(make_coordinator(requests=[{"type": "GetVariable", "key": "report_owner"}]))

        assert self._supervise(callback_client) == 0

        self.manager.for_queue.assert_called_once_with("ts")
        _, startup, _ = _read(record_path)["startup"]
        assert startup["type"] == "DeadlineCallbackStartupDetails"
        assert startup["path"] == "example.com/reports.Escalate"
        assert startup["deadline"]["id"] == "0190a5d1-0000-7000-8000-000000000001"
        assert startup["dag_run"]["run_id"] == "manual__2026-12-15"
        assert startup["bundle_info"]["name"] == "dags"
        variable = _read(record_path)["answers"][0]
        assert variable[1]["value"] == "data-team"
        callback_client.callbacks.run.assert_called_once_with(uuid.UUID(self.CALLBACK_ID))
        callback_client.callbacks.finish.assert_called_once_with(
            uuid.UUID(self.CALLBACK_ID), state=CallbackTerminalState.SUCCESS, output=None
        )

    def test_a_runtime_that_exits_non_zero_fails_the_callback(self, make_coordinator, callback_client):
        self.routed.append(make_coordinator(exit_code=1))

        with pytest.raises(RuntimeError, match="The runtime exited with code 1"):
            self._supervise(callback_client)

        callback_client.callbacks.finish.assert_called_once_with(
            uuid.UUID(self.CALLBACK_ID),
            state=CallbackTerminalState.FAILED,
            output="The runtime exited with code 1",
        )

    def test_a_runtime_too_old_to_run_callbacks_fails_the_callback_with_the_reason(
        self, make_coordinator, callback_client
    ):
        self.routed.append(make_coordinator(schema_version="2026-12-01"))

        with pytest.raises(RuntimeError, match="which cannot run callbacks"):
            self._supervise(callback_client)

        output = callback_client.callbacks.finish.call_args.kwargs["output"]
        assert output.startswith("The callback for queue 'ts' cannot run: The runtime uses ")
        assert callback_client.callbacks.finish.call_args.kwargs["state"] == CallbackTerminalState.FAILED


def test_the_first_callback_schema_version_is_the_one_that_adds_the_error_of_a_task_state():
    """The callback messages have no version change of their own, so ``TaskState.error`` marks their version."""
    from airflow.sdk.coordinators._subprocess import _CALLBACK_SCHEMA_VERSION
    from airflow.sdk.execution_time.schema import get_schema_version_migrator
    from airflow.sdk.execution_time.schema.versions import get_bundle
    from airflow.sdk.execution_time.schema.versions.v2027_02_28 import AddErrorToTaskStateAndRetryTask

    migrator = get_schema_version_migrator()
    versions_with_error = [
        version
        for version in get_bundle().version_values
        if migrator.has_change(version, AddErrorToTaskStateAndRetryTask)
    ]

    assert min(versions_with_error) == _CALLBACK_SCHEMA_VERSION


@pytest.mark.parametrize("error", [BrokenPipeError, ConnectionResetError])
def test_a_runtime_that_died_before_the_request_is_left_to_its_exit_code(error):
    process = MagicMock(spec=_PopenCallbackSubprocess)
    process.send_msg.side_effect = error

    _PopenCallbackSubprocess._send_startup_details(process, _dag_callback())

    process.send_msg.assert_called_once()
