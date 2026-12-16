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
"""Tests for the Python references in the callbacks, and the listener hooks, of a Lang SDK task."""

from __future__ import annotations

import json
import logging
import pathlib
import sys
import time
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock, patch

import httpx2
import pluggy
import pytest
import structlog
from task_sdk import FAKE_BUNDLE, make_client
from uuid6 import uuid7

from airflow.sdk._shared.listeners.listener import ListenerManager
from airflow.sdk._shared.listeners.spec import lifecycle, taskinstance
from airflow.sdk._shared.secrets_masker import _secrets_masker
from airflow.sdk.api.client import Client
from airflow.sdk.api.datamodels._generated import TaskInstance
from airflow.sdk.coordinators._task_callbacks import TaskReferenceRunner
from airflow.sdk.execution_time.supervisor import task_process_uses_exec
from airflow.sdk.serde import serialize

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

from airflow.sdk.coordinators._subprocess import _PopenActivitySubprocess

NOW = datetime(2026, 12, 15, 10, tzinfo=UTC).isoformat()
REFERENCES = "task_callback_references"

# What the Python references call. Each records what it got in the timeline file of the test, so the
# order of the references, the runtime and the API calls can be told from one list.
_REFERENCE_MODULE = """
import json
import time


def record(timeline, label, context=None, **kwargs):
    entry = {"label": label, "kwargs": kwargs}
    if context is not None:
        exception = context.get("exception")
        entry["context"] = {
            "keys": sorted(context),
            "callback": str(context["callback"].source),
            "ti": [context["ti"].task_id, context["task_instance"].run_id],
            "run_id": context["run_id"],
            "ds": context["ds"],
            "has_exception": "exception" in context,
            "exception": None if exception is None else str(exception),
            "xcom_pull": callable(context["xcom_pull"]),
        }
    with open(timeline, "a") as file:
        file.write(json.dumps(entry, default=str) + "\\n")


def raises(timeline, label, context):
    record(timeline, label)
    raise RuntimeError("the reference raised")


def slow(timeline, label, seconds=30):
    record(timeline, label)
    time.sleep(seconds)
    record(timeline, f"{label}:done")


def talk(timeline, label):
    print(f"hello from {label}")
"""

# Connects like a language SDK runtime, notes that it got the task, sends the requests of its config
# while it reads their answers, waits, and exits with the configured code. A ``wait_for`` request is
# not sent: it holds the runtime until the timeline has that label.
_FAKE_RUNTIME = """
import json
import socket
import sys
import time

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


def wait_for(label):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        with open(config["timeline"]) as file:
            if any(json.loads(line)["label"] == label for line in file):
                return
        time.sleep(0.05)
    sys.exit(f"never saw {label}")


comm = connect("--comm=")
logs = connect("--logs=")
read_frame(comm)
with open(config["timeline"], "a") as file:
    file.write(json.dumps({"label": "runtime:startup"}) + "\\n")
for number, body in enumerate(config["requests"], start=1):
    if body["type"] == "wait_for":
        wait_for(body["label"])
        continue
    payload = msgspec.msgpack.encode([number, body])
    comm.sendall(len(payload).to_bytes(4, "big") + payload)
    read_frame(comm)
time.sleep(config["sleep"])
sys.exit(config["exit_code"])
"""

# Waits for the task as the runtime above does, and never reads it: the supervisor stops it.
_RUNTIME_AWAITING_STARTUP = _FAKE_RUNTIME.replace(
    "read_frame(comm)\nwith open", "time.sleep(60)\nwith open", 1
)


class _Timeline:
    """What happened, in order: the runtime, the references and the API calls all write to one file."""

    def __init__(self, path: pathlib.Path) -> None:
        self.path = path

    def add(self, label: str) -> None:
        with self.path.open("a") as file:
            file.write(json.dumps({"label": label}) + "\n")

    def entries(self) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        return [json.loads(line) for line in self.path.read_text().splitlines()]

    def labels(self) -> list[str]:
        return [entry["label"] for entry in self.entries() if entry["label"] != "heartbeat"]

    def entry(self, label: str) -> dict[str, Any]:
        [entry] = [entry for entry in self.entries() if entry["label"] == label]
        return entry


@pytest.fixture
def timeline(tmp_path, monkeypatch) -> _Timeline:
    (tmp_path / f"{REFERENCES}.py").write_text(_REFERENCE_MODULE)
    monkeypatch.syspath_prepend(tmp_path)
    return _Timeline(tmp_path / "timeline.jsonl")


def _reference(function: str, timeline: _Timeline, label: str, **kwargs) -> dict[str, Any]:
    """Return a callback_defs entry as the serialized Dag stores it."""
    return {
        "__classname__": "airflow.sdk.definitions.callback.SyncCallback",
        "__version__": 0,
        "__data__": {
            "path": f"{REFERENCES}.{function}",
            "kwargs": {"timeline": str(timeline.path), "label": label, **kwargs},
            "executor": None,
        },
    }


def _make_ti() -> TaskInstance:
    return TaskInstance(
        id=uuid7(),
        dag_version_id=uuid7(),
        task_id="load",
        dag_id="daily_report",
        run_id="manual__2026-12-15",
        try_number=1,
        queue="typescript",
    )


SUCCEED = {"type": "SucceedTask", "state": "success", "end_date": NOW}
FAIL = {"type": "TaskState", "state": "failed", "end_date": NOW, "error": "load failed: no rows"}
RETRY = {"type": "RetryTask", "end_date": NOW, "error": "load failed: try again", "retry_reason": "no rows"}
SKIP = {"type": "TaskState", "state": "skipped", "end_date": NOW}


@pytest.fixture
def run_task(timeline, make_ti_context_dict):
    """Run a task of a fake runtime that sends *requests*, and return the supervisor once it has waited."""

    def run(
        *,
        requests: list[dict[str, Any]],
        callback_defs: dict[str, list[dict[str, Any]]] | None,
        exit_code: int = 0,
        sleep: float = 0,
        runtime: str = _FAKE_RUNTIME,
        heartbeat_status: int = 204,
        stop_after: str | None = None,
        should_retry: bool = False,
        logger=None,
        conf: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        is_dag_definition: bool = False,
    ) -> _PopenActivitySubprocess:
        ti = _make_ti()
        body = {
            **make_ti_context_dict(dag_id=ti.dag_id, run_id=ti.run_id, conf=conf),
            "callback_defs": callback_defs,
            "should_retry": should_retry,
            "params": params,
        }

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path.endswith("/run"):
                timeline.add("api:run")
                return httpx2.Response(200, json=body)
            if request.url.path.endswith("/heartbeat"):
                timeline.add("heartbeat")
                if heartbeat_status != 204 and (stop_after is None or stop_after in timeline.labels()):
                    return httpx2.Response(heartbeat_status, json={"detail": {"reason": "not_running"}})
                return httpx2.Response(204)
            if request.url.path.endswith("/state"):
                timeline.add(f"api:{json.loads(request.content)['state']}")
                return httpx2.Response(204)
            return httpx2.Response(200, json={})

        config = {
            "timeline": str(timeline.path),
            "requests": requests,
            "sleep": sleep,
            "exit_code": exit_code,
        }
        proc = _PopenActivitySubprocess.start(
            what=ti,
            dag_rel_path="dags/daily_report.native",
            bundle_info=FAKE_BUNDLE,
            client=make_client(transport=httpx2.MockTransport(handle_request)),
            logger=logger,
            command=[sys.executable, "-c", runtime, json.dumps(config)],
            subprocess_logs_to_stdout=False,
            is_dag_definition=is_dag_definition,
        )
        proc.wait()
        return proc

    return run


@pytest.fixture(autouse=True)
def _quick_heartbeats(monkeypatch):
    monkeypatch.setattr("airflow.sdk.execution_time.supervisor.MIN_HEARTBEAT_INTERVAL", 0.1)
    monkeypatch.setattr("airflow.sdk.execution_time.callback_supervisor.MIN_HEARTBEAT_INTERVAL", 0.1)


def _all_types(timeline: _Timeline) -> dict[str, list[dict[str, Any]]]:
    """Two references for every callback type, labelled ``<type>:1`` and ``<type>:2``."""
    return {
        name: [_reference("record", timeline, f"{name}:1"), _reference("record", timeline, f"{name}:2")]
        for name in (
            "on_execute_callback",
            "on_success_callback",
            "on_failure_callback",
            "on_retry_callback",
            "on_skipped_callback",
        )
    }


STARTED = ["api:run", "on_execute_callback:1", "on_execute_callback:2", "runtime:startup"]


class TestStateCallbacks:
    @pytest.mark.parametrize(
        ("request_body", "callback_type", "expected"),
        [
            pytest.param(
                SUCCEED,
                "on_success_callback",
                [*STARTED, "api:success", "on_success_callback:1", "on_success_callback:2"],
                id="success-reported-at-once",
            ),
            pytest.param(
                FAIL,
                "on_failure_callback",
                [*STARTED, "on_failure_callback:1", "on_failure_callback:2", "api:failed"],
                id="failed-held-until-they-ran",
            ),
            pytest.param(
                RETRY,
                "on_retry_callback",
                [*STARTED, "on_retry_callback:1", "on_retry_callback:2", "api:up_for_retry"],
                id="retry-held-until-they-ran",
            ),
            pytest.param(
                SKIP,
                "on_skipped_callback",
                [*STARTED, "on_skipped_callback:1", "on_skipped_callback:2", "api:skipped"],
                id="skipped-held-until-they-ran",
            ),
        ],
    )
    def test_runs_the_references_of_the_final_state_in_order_once(
        self, run_task, timeline, request_body, callback_type, expected
    ):
        run_task(requests=[request_body], callback_defs=_all_types(timeline))

        assert timeline.labels() == expected

    @pytest.mark.parametrize(
        ("request_body", "api_state"),
        [
            pytest.param(
                {
                    "type": "DeferTask",
                    "classpath": "airflow.triggers.testing.SuccessTrigger",
                    "next_method": "go",
                },
                "deferred",
                id="deferred",
            ),
            pytest.param(
                {"type": "RescheduleTask", "reschedule_date": NOW, "end_date": NOW},
                "up_for_reschedule",
                id="rescheduled",
            ),
            pytest.param({"type": "TaskState", "state": "removed", "end_date": NOW}, "removed", id="removed"),
        ],
    )
    def test_runs_no_state_references_for_a_task_that_has_not_ended_or_is_removed(
        self, run_task, timeline, request_body, api_state
    ):
        run_task(requests=[request_body], callback_defs=_all_types(timeline))

        assert timeline.labels() == [*STARTED, f"api:{api_state}"]

    def test_runs_none_for_the_servers_own_stop(self, run_task, timeline):
        run_task(
            requests=[FAIL],
            callback_defs=_all_types(timeline),
            sleep=1,
            heartbeat_status=409,
            stop_after="runtime:startup",
        )

        assert timeline.labels() == [*STARTED, "api:server_terminated"]

    def test_runs_none_for_a_task_that_never_reached_its_runtime(self, run_task, timeline):
        with conf_vars({("core", "dag_run_conf_overrides_params"): "True"}):
            run_task(
                requests=[],
                callback_defs=_all_types(timeline),
                conf={"limit": "many"},
                params={"limit": {"value": 5, "json_schema": {"type": "integer"}, "source": "dag"}},
            )

        assert timeline.labels() == ["api:run", "api:failed"]

    def test_fails_a_task_whose_runtime_exited_without_a_state_after_its_failure_references(
        self, run_task, timeline
    ):
        run_task(requests=[], callback_defs=_all_types(timeline), exit_code=1)

        assert timeline.labels() == [*STARTED, "on_failure_callback:1", "on_failure_callback:2", "api:failed"]
        assert timeline.entry("on_failure_callback:1")["kwargs"] == {}

    def test_leaves_a_runtime_that_exited_without_a_state_and_should_retry_to_the_server(
        self, run_task, timeline
    ):
        run_task(requests=[], callback_defs=_all_types(timeline), exit_code=1, should_retry=True)

        assert timeline.labels() == STARTED

    def test_runs_none_for_a_runtime_that_exited_cleanly_without_a_state(self, run_task, timeline):
        run_task(requests=[], callback_defs=_all_types(timeline))

        assert timeline.labels() == STARTED

    def test_reports_no_inferred_state_for_a_runtime_that_fails_to_exit_after_success(
        self, run_task, timeline
    ):
        run_task(requests=[SUCCEED], callback_defs=_all_types(timeline), exit_code=1)

        assert timeline.labels() == [
            *STARTED,
            "api:success",
            "on_success_callback:1",
            "on_success_callback:2",
        ]

    def test_a_reference_that_raises_does_not_stop_the_rest_or_change_the_state(self, run_task, timeline):
        callback_defs = {
            "on_execute_callback": [_reference("raises", timeline, "execute-raises")],
            "on_failure_callback": [
                _reference("raises", timeline, "failure-raises"),
                _reference("record", timeline, "failure-after"),
            ],
        }

        run_task(requests=[FAIL], callback_defs=callback_defs)

        assert timeline.labels() == [
            "api:run",
            "execute-raises",
            "runtime:startup",
            "failure-raises",
            "failure-after",
            "api:failed",
        ]

    def test_starts_no_child_for_a_task_without_references(self, run_task, timeline):
        with patch(
            "airflow.sdk.coordinators._task_callbacks._ReferenceSubprocess.start", autospec=True
        ) as mock_start:
            run_task(requests=[FAIL], callback_defs=None)

        mock_start.assert_not_called()
        assert timeline.labels() == ["api:run", "runtime:startup", "api:failed"]

    def test_gives_the_reference_the_context_of_the_task_instance_and_dag_run(self, run_task, timeline):
        run_task(
            requests=[FAIL], callback_defs={"on_failure_callback": [_reference("record", timeline, "ref")]}
        )

        [call] = [entry for entry in timeline.entries() if entry["label"] == "ref"]
        context = call["kwargs"] | call["context"]
        assert context["callback"] == "task"
        assert context["ti"] == ["load", "manual__2026-12-15"]
        assert context["run_id"] == "manual__2026-12-15"
        assert context["ds"] == "2024-12-01"
        assert context["xcom_pull"] is True
        assert context["exception"] == "load failed: no rows"
        assert {"dag_run", "ti", "task_instance", "var", "conn", "callback"} <= set(call["context"]["keys"])
        assert not {"task", "dag", "params"} & set(call["context"]["keys"])

    def test_gives_a_retry_reference_the_error_of_the_retry(self, run_task, timeline):
        run_task(
            requests=[RETRY], callback_defs={"on_retry_callback": [_reference("record", timeline, "ref")]}
        )

        assert timeline.entry("ref")["context"]["exception"] == "load failed: try again"

    @pytest.mark.parametrize(
        ("request_body", "callback_type"),
        [
            pytest.param(SUCCEED, "on_success_callback", id="success"),
            pytest.param(SKIP, "on_skipped_callback", id="skipped"),
        ],
    )
    def test_gives_no_exception_to_a_reference_of_a_state_without_an_error(
        self, run_task, timeline, request_body, callback_type
    ):
        run_task(
            requests=[request_body], callback_defs={callback_type: [_reference("record", timeline, "ref")]}
        )

        assert timeline.entry("ref")["context"]["has_exception"] is False

    @pytest.mark.enable_redact
    def test_masks_the_error_the_reference_gets(self, run_task, timeline):
        _secrets_masker().add_mask("hunter2", None)
        failed = {**FAIL, "error": "login hunter2 refused"}

        run_task(
            requests=[failed], callback_defs={"on_failure_callback": [_reference("record", timeline, "ref")]}
        )

        assert timeline.entry("ref")["context"]["exception"] == "login *** refused"

    def test_gives_the_reference_a_runtime_exit_as_its_error_when_there_is_no_other(self, run_task, timeline):
        run_task(
            requests=[],
            callback_defs={"on_failure_callback": [_reference("record", timeline, "ref")]},
            exit_code=3,
        )

        assert timeline.entry("ref")["context"]["exception"] == "The runtime exited with code 3"

    def test_decodes_the_kwargs_of_the_reference(self, run_task, timeline):
        when = serialize(datetime(2026, 1, 1, tzinfo=UTC))
        callback_defs = {
            "on_failure_callback": [_reference("record", timeline, "ref", when=when, channel="#ops")]
        }

        run_task(requests=[FAIL], callback_defs=callback_defs)

        kwargs = timeline.entry("ref")["kwargs"]
        assert kwargs["channel"] == "#ops"
        assert kwargs["when"].startswith("2026-01-01")

    def test_writes_the_output_of_the_reference_to_the_task_log(self, run_task, timeline, captured_logs):
        run_task(
            requests=[FAIL], callback_defs={"on_failure_callback": [_reference("talk", timeline, "ref")]}
        )

        assert any(
            log.get("logger") == "task.stdout" and log.get("event") == "hello from ref"
            for log in captured_logs
        )

    @patch("airflow.sdk.log.upload_to_remote", autospec=True)
    def test_leaves_the_upload_of_the_task_log_to_the_task(self, mock_upload, run_task, timeline):
        run_task(
            requests=[FAIL], callback_defs={"on_failure_callback": [_reference("record", timeline, "ref")]}
        )

        mock_upload.assert_called_once()


class TestOnExecuteCallbacks:
    def test_run_after_the_task_started_and_before_the_runtime_gets_it(self, run_task, timeline):
        run_task(requests=[SUCCEED], callback_defs=_all_types(timeline))

        assert timeline.labels()[:4] == STARTED

    def test_keep_the_task_instance_heartbeating(self, run_task, timeline):
        callback_defs = {"on_execute_callback": [_reference("slow", timeline, "slow", seconds=1)]}

        run_task(requests=[SUCCEED], callback_defs=callback_defs)

        labels = [entry["label"] for entry in timeline.entries()]
        during = labels[labels.index("slow") : labels.index("slow:done")]
        assert "heartbeat" in during

    def test_stop_the_reference_and_skip_the_runtime_when_the_server_stops_the_task(self, run_task, timeline):
        callback_defs = {
            "on_execute_callback": [
                _reference("slow", timeline, "slow"),
                _reference("record", timeline, "never-runs"),
            ],
            "on_failure_callback": [_reference("record", timeline, "failure")],
        }

        run_task(
            requests=[],
            callback_defs=callback_defs,
            runtime=_RUNTIME_AWAITING_STARTUP,
            heartbeat_status=409,
        )

        assert timeline.labels() == ["api:run", "slow", "api:server_terminated"]


class TestWindow:
    @pytest.fixture(autouse=True)
    def _short_window(self, monkeypatch):
        monkeypatch.setattr("airflow.sdk.coordinators._subprocess.TASK_OVERTIME_THRESHOLD", 1.0)

    def test_stops_a_reference_that_outlasts_the_window_and_still_reports_the_state(self, run_task, timeline):
        callback_defs = {
            "on_failure_callback": [
                _reference("slow", timeline, "slow"),
                _reference("record", timeline, "after"),
            ]
        }

        run_task(requests=[FAIL], callback_defs=callback_defs)

        assert timeline.labels() == ["api:run", "runtime:startup", "slow", "api:failed"]

    def test_counts_the_window_from_the_state_report(self, run_task, timeline, captured_logs):
        run_task(
            requests=[FAIL],
            callback_defs={"on_failure_callback": [_reference("record", timeline, "ref")]},
            sleep=3,
        )

        assert timeline.labels() == ["api:run", "runtime:startup", "api:failed"]
        assert any(
            log["event"].startswith("The time left for the callbacks") and log["skipped"] == 1
            for log in captured_logs
        )


class TestTaskReferenceRunner:
    @pytest.fixture
    def make_runner(self, make_ti_context):
        def make(callback_defs, *, heartbeat=lambda: True) -> TaskReferenceRunner:
            return TaskReferenceRunner(
                ti=_make_ti(),
                ti_context=make_ti_context().model_copy(update={"callback_defs": callback_defs}),
                dag_rel_path="dags/daily_report.native",
                client=MagicMock(spec=Client),
                logger=structlog.get_logger(logger_name="task").bind(),
                subprocess_logs_to_stdout=False,
                heartbeat=heartbeat,
            )

        return make

    @staticmethod
    def _entry(path: str) -> dict[str, Any]:
        return {"__data__": {"path": path, "kwargs": {}, "executor": None}}

    @pytest.fixture
    def mock_start(self):
        with patch(
            "airflow.sdk.coordinators._task_callbacks._ReferenceSubprocess.start", autospec=True
        ) as mock_start:
            mock_start.return_value.wait.return_value = 0
            yield mock_start

    def test_starts_no_child_for_a_type_without_references(self, make_runner, mock_start):
        make_runner({"on_success_callback": [self._entry("a.b")]}).run("on_failure_callback")

        mock_start.assert_not_called()

    def test_skips_an_entry_without_a_path_and_runs_the_rest(self, make_runner, mock_start, captured_logs):
        runner = make_runner({"on_failure_callback": [{"__data__": {}}, self._entry("a.b")]})

        runner.run("on_failure_callback")

        mock_start.assert_called_once()
        assert mock_start.call_args.kwargs["callback_path"] == "a.b"
        assert any(log["event"] == "A callback reference of the task has no path" for log in captured_logs)

    def test_logs_a_child_that_cannot_start_and_runs_the_rest(self, make_runner, mock_start, captured_logs):
        mock_start.side_effect = [OSError("fork failed"), mock_start.return_value]
        runner = make_runner({"on_failure_callback": [self._entry("a.first"), self._entry("a.second")]})

        runner.run("on_failure_callback")

        assert [call.kwargs["callback_path"] for call in mock_start.call_args_list] == ["a.first", "a.second"]
        assert any(log["event"] == "Failed to run a Python callback reference" for log in captured_logs)

    def test_logs_a_child_that_exits_non_zero(self, make_runner, mock_start, captured_logs):
        mock_start.return_value.wait.return_value = 1

        make_runner({"on_failure_callback": [self._entry("a.b")]}).run("on_failure_callback")

        assert any(
            log["event"] == "A Python callback reference failed" and log["exit_code"] == 1
            for log in captured_logs
        )

    def test_starts_no_more_children_once_the_server_stopped_the_task(self, make_runner, mock_start):
        def stop_the_task(**kwargs):
            assert kwargs["heartbeat"]() is False
            return mock_start.return_value

        mock_start.side_effect = stop_the_task
        runner = make_runner(
            {"on_failure_callback": [self._entry("a.first"), self._entry("a.second")]},
            heartbeat=lambda: False,
        )

        runner.run("on_failure_callback")

        mock_start.assert_called_once()

    def test_starts_no_child_after_the_deadline(self, make_runner, mock_start, captured_logs):
        runner = make_runner({"on_failure_callback": [self._entry("a.first"), self._entry("a.second")]})

        runner.run("on_failure_callback", deadline=time.monotonic() - 1)

        mock_start.assert_not_called()
        assert any(log.get("skipped") == 2 for log in captured_logs)

    def test_passes_the_deadline_and_the_task_log_to_the_child(self, make_runner, mock_start):
        runner = make_runner({"on_failure_callback": [self._entry("a.b")]})
        deadline = time.monotonic() + 100

        runner.run("on_failure_callback", deadline=deadline)

        kwargs = mock_start.call_args.kwargs
        assert kwargs["deadline"] == deadline
        assert kwargs["logger"] is runner.logger
        assert kwargs["callback_kwargs_encoding"] == "serde"
        assert "bundle_info" not in kwargs


hookimpl = pluggy.HookimplMarker("airflow")

_CRON = {
    "__type": "airflow.timetables.trigger.CronTriggerTimetable",
    "__var": {"expression": "0 3 * * *", "timezone": "UTC", "interval": 0.0, "run_immediately": False},
}
TASK_STARTED = {
    "type": "TaskStarted",
    "task_type": "Task",
    "owner": "bob",
    "dag": {"owner": "alice", "tags": ["etl"], "timetable": _CRON},
    "inlets": [{"name": "raw", "uri": "s3://bucket/raw/", "type": "Asset"}],
}
HOOKS_RAN = {"type": "wait_for", "label": "hook:running"}


class _RecordingListener:
    """
    Writes each hook it gets to the timeline, from the Python sidecar process that runs it.

    The sidecar forks from the test process, so what a test sets here reaches it.
    """

    timeline: pathlib.Path
    raises: frozenset[str] = frozenset()
    sleeps: dict[str, float] = {}

    def _record(self, hook: str, label: str, **details: Any) -> None:
        with self.timeline.open("a") as file:
            file.write(json.dumps({"label": label, "details": details}, default=str) + "\n")
        if hook in self.sleeps:
            time.sleep(self.sleeps[hook])
        if hook in self.raises:
            raise RuntimeError(f"{hook} raised")

    @hookimpl
    def on_starting(self, component):
        self._record("on_starting", "hook:starting", component=type(component).__name__)

    @hookimpl
    def before_stopping(self, component):
        self._record("before_stopping", "hook:before_stopping")

    @hookimpl
    def on_task_instance_running(self, previous_state, task_instance):
        task = task_instance.task
        self._record(
            "on_task_instance_running",
            "hook:running",
            previous_state=previous_state,
            state=task_instance.state,
            ids=[task_instance.dag_id, task_instance.task_id, task_instance.run_id],
            task_type=task.task_type,
            owner=task.owner,
            dag_owner=task.dag.owner,
            tags=sorted(task.dag.tags),
            inlets=[asset.uri for asset in task.inlets],
            summary=task.dag.timetable.summary,
            dag_run=task_instance.get_template_context()["dag_run"].run_id,
        )

    @hookimpl
    def on_task_instance_success(self, previous_state, task_instance):
        events = task_instance.get_template_context()["outlet_events"]
        self._record(
            "on_task_instance_success",
            "hook:success",
            state=task_instance.state,
            outlet_extras=[accessor.extra for accessor in events._dict.values()],
        )

    @hookimpl
    def on_task_instance_failed(self, previous_state, task_instance, error):
        self._record("on_task_instance_failed", "hook:failed", state=task_instance.state, error=error)

    @hookimpl
    def on_task_instance_skipped(self, previous_state, task_instance):
        self._record("on_task_instance_skipped", "hook:skipped", state=task_instance.state)


@pytest.fixture
def listeners(timeline, monkeypatch) -> type[_RecordingListener]:
    """Register a listener whose hooks the sidecar of a task writes to the timeline."""
    if task_process_uses_exec():
        pytest.skip("The sidecar is a fresh interpreter, which does not inherit the listener of this process")
    manager = ListenerManager()
    manager.add_hookspecs(lifecycle)
    manager.add_hookspecs(taskinstance)
    manager.add_listener(_RecordingListener())
    monkeypatch.setattr(_RecordingListener, "timeline", timeline.path, raising=False)
    monkeypatch.setattr(_RecordingListener, "raises", frozenset())
    monkeypatch.setattr(_RecordingListener, "sleeps", {})
    monkeypatch.setattr("airflow.sdk.listener.get_listener_manager", lambda: manager)
    return _RecordingListener


class TestListenerHooks:
    @pytest.mark.parametrize(
        ("request_body", "state_hook", "api_state", "references"),
        [
            pytest.param(
                SUCCEED,
                "hook:success",
                "api:success",
                ["api:success", "on_success_callback:1"],
                id="success-reported-before-its-references",
            ),
            pytest.param(
                FAIL,
                "hook:failed",
                "api:failed",
                ["on_failure_callback:1"],
                id="failed-held-until-the-hooks-ran",
            ),
            pytest.param(
                RETRY,
                "hook:failed",
                "api:up_for_retry",
                ["on_retry_callback:1"],
                id="retry-held-until-the-hooks-ran",
            ),
            pytest.param(
                SKIP,
                "hook:skipped",
                "api:skipped",
                ["on_skipped_callback:1"],
                id="skipped-held-until-the-hooks-ran",
            ),
        ],
    )
    def test_fires_the_hooks_as_a_python_task_does_after_the_references_of_the_state(
        self, run_task, timeline, listeners, request_body, state_hook, api_state, references
    ):
        run_task(
            requests=[TASK_STARTED, HOOKS_RAN, request_body],
            callback_defs={
                callback_type: [_reference("record", timeline, f"{callback_type}:1")]
                for callback_type in (
                    "on_success_callback",
                    "on_failure_callback",
                    "on_retry_callback",
                    "on_skipped_callback",
                )
            },
            is_dag_definition=True,
        )

        held = [api_state] if api_state != "api:success" else []
        assert timeline.labels() == [
            "api:run",
            "runtime:startup",
            "hook:starting",
            "hook:running",
            *references,
            state_hook,
            "hook:before_stopping",
            *held,
        ]

    def test_gives_the_running_hook_the_task_the_runtime_described(self, run_task, timeline, listeners):
        run_task(requests=[TASK_STARTED, HOOKS_RAN, SUCCEED], callback_defs=None, is_dag_definition=True)

        assert timeline.entry("hook:starting")["details"] == {"component": "TaskRunnerMarker"}
        assert timeline.entry("hook:running")["details"] == {
            "previous_state": "queued",
            "state": "running",
            "ids": ["daily_report", "load", "manual__2026-12-15"],
            "task_type": "Task",
            "owner": "bob",
            "dag_owner": "alice",
            "tags": ["etl"],
            "inlets": ["s3://bucket/raw"],
            "summary": "0 3 * * *",
            "dag_run": "manual__2026-12-15",
        }

    def test_gives_the_success_hook_the_outlet_events_the_task_reported(self, run_task, timeline, listeners):
        succeed = {
            **SUCCEED,
            "outlet_events": [
                {"dest_asset_key": {"name": "clean", "uri": "s3://bucket/clean"}, "extra": {"rows": 3}}
            ],
        }

        run_task(requests=[TASK_STARTED, HOOKS_RAN, succeed], callback_defs=None, is_dag_definition=True)

        assert timeline.entry("hook:success")["details"] == {
            "state": "success",
            "outlet_extras": [{"rows": 3}],
        }

    @pytest.mark.parametrize(
        ("request_body", "state"),
        [pytest.param(FAIL, "failed", id="failed"), pytest.param(RETRY, "up_for_retry", id="retry")],
    )
    def test_gives_the_failed_hook_the_state_and_the_error(
        self, run_task, timeline, listeners, request_body, state
    ):
        run_task(requests=[TASK_STARTED, HOOKS_RAN, request_body], callback_defs=None, is_dag_definition=True)

        assert timeline.entry("hook:failed")["details"] == {
            "state": state,
            "error": request_body["error"],
        }

    @pytest.mark.enable_redact
    def test_masks_the_error_the_failed_hook_gets(self, run_task, timeline, listeners):
        _secrets_masker().add_mask("hunter2", None)
        fail = {**FAIL, "error": "login hunter2 refused"}

        run_task(requests=[TASK_STARTED, HOOKS_RAN, fail], callback_defs=None, is_dag_definition=True)

        assert timeline.entry("hook:failed")["details"]["error"] == "login *** refused"

    def test_fires_the_failed_hook_for_a_runtime_that_exited_without_a_state(
        self, run_task, timeline, listeners
    ):
        run_task(requests=[TASK_STARTED, HOOKS_RAN], callback_defs=None, exit_code=1, is_dag_definition=True)

        assert timeline.labels()[-3:] == ["hook:failed", "hook:before_stopping", "api:failed"]
        assert timeline.entry("hook:failed")["details"]["error"] == "The runtime exited with code 1"

    def test_fires_only_the_hooks_around_a_task_that_has_not_ended(self, run_task, timeline, listeners):
        defer = {
            "type": "DeferTask",
            "classpath": "airflow.triggers.testing.SuccessTrigger",
            "next_method": "go",
        }

        run_task(requests=[TASK_STARTED, HOOKS_RAN, defer], callback_defs=None, is_dag_definition=True)

        assert timeline.labels() == [
            "api:run",
            "runtime:startup",
            "hook:starting",
            "hook:running",
            "api:deferred",
            "hook:before_stopping",
        ]

    def test_fires_none_for_the_servers_own_stop(self, run_task, timeline, listeners):
        run_task(
            requests=[TASK_STARTED, HOOKS_RAN, FAIL],
            callback_defs=None,
            sleep=1,
            heartbeat_status=409,
            stop_after="hook:running",
            is_dag_definition=True,
        )

        assert timeline.labels() == [
            "api:run",
            "runtime:startup",
            "hook:starting",
            "hook:running",
            "api:server_terminated",
        ]

    def test_fires_none_when_no_listener_is_registered(self, run_task, timeline, monkeypatch):
        if task_process_uses_exec():
            pytest.skip(
                "The sidecar is a fresh interpreter, which does not inherit the empty listener manager"
            )
        manager = ListenerManager()
        manager.add_hookspecs(lifecycle)
        manager.add_hookspecs(taskinstance)
        monkeypatch.setattr("airflow.sdk.listener.get_listener_manager", lambda: manager)

        run_task(requests=[TASK_STARTED, FAIL], callback_defs=None, is_dag_definition=True)

        assert timeline.labels() == ["api:run", "runtime:startup", "api:failed"]

    def test_fires_none_for_a_stub_task_handler(self, run_task, timeline, listeners):
        run_task(requests=[TASK_STARTED, FAIL], callback_defs=None, is_dag_definition=False)

        assert timeline.labels() == ["api:run", "runtime:startup", "api:failed"]

    @pytest.mark.log_level(logging.DEBUG)
    def test_fires_none_for_a_runtime_that_sends_no_task_started(
        self, run_task, timeline, listeners, captured_logs
    ):
        run_task(requests=[FAIL], callback_defs=None, is_dag_definition=True)

        assert timeline.labels() == ["api:run", "runtime:startup", "api:failed"]
        assert any(
            log["event"] == "The runtime sent no TaskStarted, so no listener hook fires"
            for log in captured_logs
        )

    def test_a_hook_that_raises_does_not_change_the_state_or_stop_the_other_hooks(
        self, run_task, timeline, listeners, captured_logs
    ):
        listeners.raises = frozenset({"on_task_instance_running", "on_task_instance_failed"})

        run_task(requests=[TASK_STARTED, HOOKS_RAN, FAIL], callback_defs=None, is_dag_definition=True)

        assert timeline.labels() == [
            "api:run",
            "runtime:startup",
            "hook:starting",
            "hook:running",
            "hook:failed",
            "hook:before_stopping",
            "api:failed",
        ]
        assert any(
            log["event"] == "The Python sidecar call failed; using its fallback"
            and log["call"] == "OnTaskInstanceRunning"
            for log in captured_logs
        )

    def test_a_hook_that_runs_past_its_timeout_is_stopped_and_the_next_hook_runs(
        self, run_task, timeline, listeners, captured_logs
    ):
        listeners.sleeps = {"on_task_instance_failed": 60}

        started = time.monotonic()
        with conf_vars({("sdk", "sidecar_hook_timeout"): "0.5"}):
            run_task(requests=[TASK_STARTED, HOOKS_RAN, FAIL], callback_defs=None, is_dag_definition=True)

        assert time.monotonic() - started < 30
        assert timeline.labels()[-3:] == ["hook:failed", "hook:before_stopping", "api:failed"]
        assert any(
            log["event"] == "The Python sidecar call failed; using its fallback"
            and log["call"] == "OnTaskInstanceFailed"
            for log in captured_logs
        )

    def test_stops_the_hooks_that_outlast_the_window_and_still_reports_the_state(
        self, run_task, timeline, listeners, monkeypatch, captured_logs
    ):
        monkeypatch.setattr("airflow.sdk.coordinators._subprocess.TASK_OVERTIME_THRESHOLD", 1.0)
        listeners.sleeps = {"on_task_instance_failed": 60}

        started = time.monotonic()
        with conf_vars({("sdk", "sidecar_hook_timeout"): "60"}):
            run_task(requests=[TASK_STARTED, HOOKS_RAN, FAIL], callback_defs=None, is_dag_definition=True)

        assert time.monotonic() - started < 30
        assert timeline.labels() == [
            "api:run",
            "runtime:startup",
            "hook:starting",
            "hook:running",
            "hook:failed",
            "api:failed",
        ]
        [warning] = [
            log for log in captured_logs if log["event"].startswith("The listener hooks did not finish")
        ]
        assert warning["unanswered"] == ["OnTaskInstanceFailed", "BeforeStopping"]

    def test_keeps_the_task_instance_heartbeating_while_the_hooks_run(self, run_task, timeline, listeners):
        listeners.sleeps = {"on_task_instance_failed": 1}

        run_task(requests=[TASK_STARTED, HOOKS_RAN, FAIL], callback_defs=None, is_dag_definition=True)

        labels = [entry["label"] for entry in timeline.entries()]
        assert "heartbeat" in labels[labels.index("hook:failed") : labels.index("api:failed")]
