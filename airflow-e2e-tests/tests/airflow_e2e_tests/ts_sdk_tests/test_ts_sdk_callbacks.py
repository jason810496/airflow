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
End-to-end tests of callbacks and deadline alerts in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_callbacks.py -xvs

``ts-sdk/example/src/features/callbacks.ts`` declares ``ts_callbacks`` and a few Dags that each show one case:
a deadline that passes, a Dag callback that throws, a task Airflow fails after its runtime is gone, a failure
callback that holds its task in ``running``, and a success callback that outlasts ``[core] task_success_overtime``.
``ts_callbacks_stub`` is a Python Dag whose stub tasks are TypeScript handlers, and ``dags/callbacks_invalid.py`` gives
a stub task its own callback, which the Dag processor refuses.

A task callback writes to the task log. A Dag callback runs in the Dag processor and a Python reference in a worker
or the Dag processor, and the REST API serves neither log. So every callback also appends a line to a file in
``$CALLBACK_MARK_DIR``, which the stack shares with the host, and the tests read those lines. The deadline route of
the UI shows the callbacks of a missed deadline.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http import HTTPStatus
from pathlib import Path

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_TS_TASK_TIMEOUT = 600
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120
# A Dag callback waits for the Dag processor, and a deadline callback for the scheduler and a worker.
_MARK_TIMEOUT = 180
# The success callback that outlasts the overtime is stopped 20 seconds after the task, the default overtime.
_OVERTIME_TIMEOUT = 180
# The Dag processor needs a few parse intervals to report a file it refuses.
_IMPORT_ERROR_TIMEOUT = 300
# How long to wait for a callback that must not run, once one that must has.
_SETTLE = 3
_POLL_INTERVAL = 1

_DAG_ID = "ts_callbacks"
_DEADLINE_DAG_ID = "ts_callbacks_deadline"
_THROW_DAG_ID = "ts_callbacks_throw"
_INTERRUPT_DAG_ID = "ts_callbacks_interrupt"
_WINDOW_DAG_ID = "ts_callbacks_window"
_OVERTIME_DAG_ID = "ts_callbacks_overtime"
_STUB_DAG_ID = "ts_callbacks_stub"
_INVALID_DAG_ID = "ts_callbacks_invalid"
_INVALID_DAG_FILE = "callbacks_invalid.py"

# The files the example's callbacks append to.
_TS_MARKS = "ts-callbacks.jsonl"
_PY_MARKS = "py-callbacks.jsonl"
_LISTENER_MARKS = "listener.jsonl"


class _Marks:
    """The marker files of the stack, one JSON object per line."""

    def __init__(self, directory: Path):
        self.directory = directory

    def read(self, file: str, **where) -> list[dict]:
        """Return the lines of *file* whose fields equal *where*, in the order they were written."""
        path = self.directory / file
        if not path.exists():
            return []
        lines = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
        return [line for line in lines if all(line.get(key) == value for key, value in where.items())]

    def wait(self, file: str, count: int = 1, **where) -> list[dict]:
        """Wait for *count* matching lines, and return what is there when they arrive or the time is up."""
        deadline = time.monotonic() + _MARK_TIMEOUT
        while True:
            found = self.read(file, **where)
            if len(found) >= count or time.monotonic() > deadline:
                return found
            time.sleep(_POLL_INTERVAL)

    def once(self, file: str, **where) -> dict:
        """Wait for a matching line, give a second one time to show up, and return the only one."""
        self.wait(file, **where)
        time.sleep(_SETTLE)
        (line,) = self.read(file, **where)
        return line


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: list[dict]

    @property
    def states(self) -> dict[str, str]:
        return {ti["task_id"]: ti["state"] for ti in self.tis}

    def xcom(self, task_id: str):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value"
        )["value"]

    def log(self, task_id: str, try_number: int = 1) -> list[dict]:
        """The records of one try. The run has ended, so the log only needs a moment to be served."""
        deadline = time.monotonic() + _LOG_FETCH_TIMEOUT
        while True:
            try:
                resp = self.client.get_task_logs(
                    dag_id=self.dag_id, run_id=self.run_id, task_id=task_id, try_number=try_number
                )
                records = [entry for entry in resp.get("content", []) if isinstance(entry, dict)]
            except requests.HTTPError as exc:
                if exc.response is None or exc.response.status_code != HTTPStatus.NOT_FOUND:
                    raise
                records = []
            if records or time.monotonic() > deadline:
                return records
            time.sleep(3)

    def log_has(self, task_id: str, text: str, try_number: int = 1) -> bool:
        return any(text in str(record.get("event", "")) for record in self.log(task_id, try_number))


def _wait_until(description: str, check: Callable[[], object], timeout: float = _MARK_TIMEOUT):
    deadline = time.monotonic() + timeout
    while True:
        if result := check():
            return result
        if time.monotonic() > deadline:
            raise TimeoutError(f"Timed out after {timeout} seconds waiting for {description}.")
        time.sleep(_POLL_INTERVAL)


def _trigger(client: AirflowClient, dag_id: str, conf: dict | None = None) -> str:
    client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    client.un_pause_dag(dag_id)
    body = {"logical_date": datetime.now(UTC).isoformat(), "conf": conf or {}}
    return client.trigger_dag(dag_id, json=body)["dag_run_id"]


def _follow(
    client: AirflowClient, dag_id: str, run_id: str, on_poll: Callable[[list[dict]], None] | None = None
) -> _Run:
    """Poll the run until it ends. *on_poll* sees the task instances of every poll."""
    deadline = time.monotonic() + _TS_TASK_TIMEOUT
    while True:
        # The state first, so the task instances read next are the final ones when the run has ended.
        state = client.get_dag_run(dag_id=dag_id, run_id=run_id)["state"]
        tis = client.get_task_instances(dag_id=dag_id, run_id=run_id)["task_instances"]
        if on_poll:
            on_poll(tis)
        if state in {"success", "failed"}:
            return _Run(client, dag_id, run_id, state, tis)
        if time.monotonic() > deadline:
            raise TimeoutError(f"Run {run_id} of {dag_id} did not end within {_TS_TASK_TIMEOUT} seconds.")
        time.sleep(_POLL_INTERVAL)


def _run_dag(client: AirflowClient, dag_id: str, conf: dict | None = None) -> _Run:
    return _follow(client, dag_id, _trigger(client, dag_id, conf))


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    return AirflowClient()


@pytest.fixture(scope="module")
def marks(airflow_callback_marks_path) -> _Marks:
    return _Marks(airflow_callback_marks_path)


@pytest.fixture(scope="module")
def default_run(client) -> _Run:
    return _run_dag(client, _DAG_ID)


@pytest.fixture(scope="module")
def failed_run(client) -> _Run:
    return _run_dag(client, _DAG_ID, conf={"fail": True})


@dataclass
class _DeadlineRun:
    run: _Run
    # The line `escalate` wrote, and the state of the run when the line was there.
    mark: dict
    state_then: str


@pytest.fixture(scope="module")
def deadline_run(client, marks) -> _DeadlineRun:
    run_id = _trigger(client, _DEADLINE_DAG_ID)
    # The alert is 5 seconds, and the task runs for 30.
    mark = _wait_until(
        "the deadline callback",
        lambda: next(iter(marks.read(_TS_MARKS, name="escalate", run=run_id)), None),
    )
    state_then = client.get_dag_run(dag_id=_DEADLINE_DAG_ID, run_id=run_id)["state"]
    return _DeadlineRun(_follow(client, _DEADLINE_DAG_ID, run_id), mark, state_then)


@pytest.fixture(scope="module")
def throw_run(client) -> _Run:
    return _run_dag(client, _THROW_DAG_ID)


@pytest.fixture(scope="module")
def interrupt_run(client) -> _Run:
    return _run_dag(client, _INTERRUPT_DAG_ID)


@dataclass
class _WindowRun:
    run: _Run
    # The states `fail_slow` showed while its failure callback ran.
    states_during_callback: set[str] = field(default_factory=set)


@pytest.fixture(scope="module")
def window_run(client, marks) -> _WindowRun:
    run_id = _trigger(client, _WINDOW_DAG_ID)
    seen: set[str] = set()

    def note(tis: list[dict]) -> None:
        # The callback writes a line when it starts and another when it ends.
        started = marks.read(_TS_MARKS, name="onFailure:fail_slow:start", run=run_id)
        ended = marks.read(_TS_MARKS, name="onFailure:fail_slow:end", run=run_id)
        if started and not ended:
            seen.update(ti["state"] for ti in tis if ti["task_id"] == "fail_slow")

    return _WindowRun(_follow(client, _WINDOW_DAG_ID, run_id, on_poll=note), seen)


@pytest.fixture(scope="module")
def overtime_run(client) -> _Run:
    return _run_dag(client, _OVERTIME_DAG_ID)


@pytest.fixture(scope="module")
def stub_run(client) -> _Run:
    return _run_dag(client, _STUB_DAG_ID)


# Task callbacks, in the task's own log and in the marker file.


def test_a_successful_run_runs_the_callbacks_of_each_task_state(default_run, marks):
    assert default_run.state == "success", default_run.states
    assert default_run.states == {"ok": "success", "flaky": "success", "boom": "success"}

    def names(task: str, count: int) -> list[tuple[str, int]]:
        lines = marks.wait(_TS_MARKS, count, run=default_run.run_id, task=task)
        return [(line["name"], line["try"]) for line in lines]

    assert names("ok", 2) == [("onExecute:ok", 1), ("onSuccess:ok", 1)]
    assert names("boom", 2) == [("onExecute:boom", 1), ("onSuccess:boom", 1)]
    # The first try fails and retries, so it runs onRetry; the second try succeeds.
    assert names("flaky", 4) == [
        ("onExecute:flaky", 1),
        ("onRetry:flaky", 1),
        ("onExecute:flaky", 2),
        ("onSuccess:flaky", 2),
    ]


def test_a_retried_task_passes_its_error_to_the_retry_callback(default_run, marks):
    (retry,) = marks.wait(_TS_MARKS, name="onRetry:flaky", run=default_run.run_id)

    assert retry["source"] == "task"
    assert retry["error"] == "flaky first try"


def test_task_callbacks_write_to_the_task_log(default_run):
    assert default_run.log_has("ok", "callback: onExecute:ok")
    assert default_run.log_has("ok", "callback: onSuccess:ok")
    assert default_run.log_has("flaky", "callback: onRetry:flaky", try_number=1)
    assert not default_run.log_has("flaky", "callback: onRetry:flaky", try_number=2)
    assert default_run.log_has("flaky", "callback: onSuccess:flaky", try_number=2)


def test_a_failed_task_runs_its_failure_callback_and_the_python_reference(failed_run, marks):
    assert failed_run.states == {"ok": "success", "flaky": "success", "boom": "failed"}

    lines = marks.wait(_TS_MARKS, 2, run=failed_run.run_id, task="boom")
    assert [line["name"] for line in lines] == ["onExecute:boom", "onFailure:boom"]
    assert lines[1]["error"] == "boom failed"
    assert failed_run.log_has("boom", "callback: onFailure:boom")
    # The Python reference of the failure callback runs on the worker, after the function.
    reference = marks.once(_PY_MARKS, run_id=failed_run.run_id, channel="#boom")
    assert reference["task"] == "boom"
    assert reference["dag_id"] == _DAG_ID
    assert reference["exception"] == "boom failed"


def test_a_skipped_task_runs_its_skipped_callback(window_run, marks):
    run = window_run.run

    assert run.states["skip_me"] == "skipped"
    lines = marks.wait(_TS_MARKS, 2, run=run.run_id, task="skip_me")
    assert [line["name"] for line in lines] == ["onExecute:skip_me", "onSkipped:skip_me"]


def test_a_failed_task_stays_running_while_its_failure_callback_runs(window_run, marks):
    run = window_run.run

    assert run.states["fail_slow"] == "failed"
    assert window_run.states_during_callback == {"running"}
    # The callback ran to its end, and then the task ended as failed.
    assert marks.wait(_TS_MARKS, name="onFailure:fail_slow:end", run=run.run_id)


def test_a_success_callback_past_the_overtime_is_stopped_and_the_task_stays_success(overtime_run, marks):
    run = overtime_run

    assert run.state == "success", run.states
    assert run.states == {"late_success": "success"}
    assert marks.wait(_TS_MARKS, name="onSuccess:late_success:start", run=run.run_id)
    # The supervisor stops the runtime when the overtime is up, so the callback never reaches its end line.
    stopped = _wait_until(
        "the overtime stop in the task log",
        lambda: run.log_has("late_success", "Task success overtime reached"),
        _OVERTIME_TIMEOUT,
    )
    assert stopped
    assert not marks.read(_TS_MARKS, name="onSuccess:late_success:end", run=run.run_id)
    # The Python reference follows the function in the same window, which is over.
    assert not marks.read(_PY_MARKS, run_id=run.run_id)


# Dag callbacks, run in the Dag processor.


def test_a_successful_run_runs_the_success_callbacks_of_the_dag(default_run, marks):
    function = marks.once(_TS_MARKS, name="notifyTeam", run=default_run.run_id)
    reference = marks.once(_PY_MARKS, run_id=default_run.run_id, channel="#ops")

    assert function["source"] == "dag"
    assert function["reason"] == "success"
    assert reference["dag_id"] == _DAG_ID
    assert reference["reason"] == "success"
    assert not marks.read(_TS_MARKS, name="page", run=default_run.run_id)


def test_a_failed_run_runs_the_failure_callback_of_the_dag_once(failed_run, marks):
    assert failed_run.state == "failed", failed_run.states

    page = marks.once(_TS_MARKS, name="page", run=failed_run.run_id)

    assert page["source"] == "dag"
    assert page["reason"] == "task_failure"
    assert not marks.read(_TS_MARKS, name="notifyTeam", run=failed_run.run_id)
    assert not marks.read(_PY_MARKS, run_id=failed_run.run_id, channel="#ops")


def test_a_dag_callback_that_throws_does_not_stop_the_ones_after_it(throw_run, marks):
    assert throw_run.state == "failed", throw_run.states

    # onFailureCallback is [page, explode, notifyTeam].
    page = marks.once(_TS_MARKS, name="page", run=throw_run.run_id)
    notify = marks.once(_TS_MARKS, name="notifyTeam", run=throw_run.run_id)

    assert page["source"] == notify["source"] == "dag"
    lines = marks.read(_TS_MARKS, run=throw_run.run_id)
    assert [line["name"] for line in lines] == ["page", "notifyTeam"]


def test_a_task_that_lost_its_runtime_runs_its_failure_callback_in_the_dag_processor(interrupt_run, marks):
    assert interrupt_run.state == "failed", interrupt_run.states
    assert interrupt_run.states == {"slow": "failed"}

    page = marks.once(_TS_MARKS, name="pageTask", run=interrupt_run.run_id)

    assert page["source"] == "task"
    assert page["task"] == "slow"
    # The error says how Airflow found the task, which the stack's executor words.
    assert page["error"]


# Deadline alerts.


def test_the_alerts_of_a_dag_are_stored_with_their_references(client):
    client.wait_for_dag(_DAG_ID, timeout=_TS_TASK_TIMEOUT)

    alerts = {alert["name"]: alert for alert in client.get_deadline_alerts(_DAG_ID)}

    assert {name: (alert["reference_type"], alert["interval"]) for name, alert in alerts.items()} == {
        "sla": ("DagRunQueuedAtDeadline", 3600.0),
        "py": ("DagRunLogicalDateDeadline", 7200.0),
        # A reference a plugin registers, which the Dag names by its import path.
        "rt": ("EveryRun", 600.0),
    }


def test_a_missed_deadline_calls_the_function_while_the_run_goes_on(deadline_run):
    assert deadline_run.state_then == "running"
    assert deadline_run.mark["source"] == "deadline"
    assert deadline_run.mark["task"] is None
    assert deadline_run.mark["deadline"]


def test_the_deadline_callback_does_not_change_the_run(deadline_run):
    assert deadline_run.run.state == "success", deadline_run.run.states
    assert deadline_run.run.states == {"slow": "success"}


def test_the_deadline_is_missed_and_its_callback_succeeded(client, deadline_run):
    run = deadline_run.run

    deadline = _wait_until(
        "the deadline callback to succeed",
        lambda: next(
            (
                d
                for d in client.get_dag_run_deadlines(_DEADLINE_DAG_ID, run.run_id)
                if d["callback_state"] == "success"
            ),
            None,
        ),
    )

    assert deadline["id"] == deadline_run.mark["deadline"]
    assert deadline["missed"] is True
    assert deadline["alert_name"] == "sla"
    assert deadline["callback_path"] == "escalate"


def test_the_deadline_callback_logs_on_the_worker(client, deadline_run):
    run = deadline_run.run
    (deadline,) = client.get_dag_run_deadlines(_DEADLINE_DAG_ID, run.run_id)

    def log_events():
        content = client.get_callback_logs(_DEADLINE_DAG_ID, run.run_id, deadline["callback_id"])["content"]
        return [str(entry.get("event", "")) for entry in content if isinstance(entry, dict)]

    events = _wait_until("the callback log", lambda: log_events() or None)

    assert "callback: escalate" in events


# Listeners.


def test_a_listener_sees_each_try_of_the_tasks(default_run, marks):
    def hooks(task: str, count: int) -> list[str]:
        lines = marks.wait(_LISTENER_MARKS, count, run_id=default_run.run_id, task_id=task)
        return [line["hook"] for line in lines]

    # Each try ends with before_stopping, as it does in a Python task runner.
    assert hooks("ok", 3) == ["on_task_instance_running", "on_task_instance_success", "before_stopping"]
    assert hooks("flaky", 6) == [
        "on_task_instance_running",
        "on_task_instance_failed",
        "before_stopping",
        "on_task_instance_running",
        "on_task_instance_success",
        "before_stopping",
    ]


def test_a_listener_reads_the_task_instance_as_it_does_for_a_python_task(default_run, marks):
    lines = marks.wait(_LISTENER_MARKS, 4, run_id=default_run.run_id, task_id="flaky")
    failed = next(line for line in lines if line["hook"] == "on_task_instance_failed")
    running = lines[0]

    assert failed["state"] == "up_for_retry"
    assert failed["error"] == "flaky first try"
    assert running["state"] == "running"
    assert running["try_number"] == 1
    assert running["task_type"] == "TypeScriptOperator"
    assert running["dag_tags"] == ["callbacks", "typescript"]


def test_a_listener_sees_a_failed_task(failed_run, marks):
    (failed,) = marks.wait(
        _LISTENER_MARKS, run_id=failed_run.run_id, task_id="boom", hook="on_task_instance_failed"
    )

    assert failed["state"] == "failed"
    assert failed["error"] == "boom failed"


def test_a_listener_sees_a_task_stop_once_per_try(default_run, marks):
    tries = {"ok": 1, "flaky": 2, "boom": 1}
    for task, count in tries.items():
        stops = marks.wait(
            _LISTENER_MARKS, count, run_id=default_run.run_id, task_id=task, hook="before_stopping"
        )

        assert [stop["try_number"] for stop in stops] == list(range(1, count + 1)), task
        assert {stop["component"] for stop in stops} == {"TaskRunnerMarker"}


def test_a_listener_sees_a_skipped_task(window_run, marks):
    (skipped,) = marks.wait(
        _LISTENER_MARKS, run_id=window_run.run.run_id, task_id="skip_me", hook="on_task_instance_skipped"
    )

    assert skipped["state"] == "skipped"


# Python Dag with stub TaskHandler.


def test_a_stub_task_runs_without_callbacks_and_the_dag_callback_still_runs(stub_run, marks):
    assert stub_run.state == "failed", stub_run.states
    assert stub_run.states == {"stub_ok": "success", "stub_fail": "failed"}
    assert stub_run.xcom("stub_ok") == "stub ok"

    # The Dag is Python, so its callback is the Python function from the Dag file.
    reference = marks.once(_PY_MARKS, run_id=stub_run.run_id)

    assert reference["channel"] == "#stub"
    assert reference["dag_id"] == _STUB_DAG_ID
    assert reference["reason"] == "task_failure"
    assert not marks.read(_TS_MARKS, run=stub_run.run_id)


def test_a_stub_task_with_its_own_callback_is_an_import_error(client):
    deadline = time.monotonic() + _IMPORT_ERROR_TIMEOUT
    while True:
        errors = [e for e in client.list_import_errors() if _INVALID_DAG_FILE in e["filename"]]
        if errors or time.monotonic() > deadline:
            break
        time.sleep(3)

    assert errors, f"no import error for {_INVALID_DAG_FILE}"
    assert "@task.stub does not support `on_failure_callback`" in errors[0]["stack_trace"]
    with pytest.raises(requests.HTTPError) as exc_info:
        client.get_dag(_INVALID_DAG_ID)
    assert exc_info.value.response.status_code == HTTPStatus.NOT_FOUND
