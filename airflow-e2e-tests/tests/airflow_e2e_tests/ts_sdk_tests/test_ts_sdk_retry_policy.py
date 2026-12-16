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
End-to-end tests of retry policies in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_retry_policy.py -xvs

``ts-sdk/example/src/features/retry-policy.ts`` declares ``ts_retry_policy``. Its Dag sets a chain of SDK rules and
the Python policy ``StatusPolicy`` from ``plugins/ts_example_retry_policies.py``, and each task meets the chain in
a different way: it inherits it, replaces it, opts out, or throws ``FailTaskError``. ``ts_retry_policy_stub`` is a
Python Dag whose stub tasks take no policy, and ``dags/retry_policy_invalid.py`` gives a stub task its own, which
the Dag processor refuses.

The tests read what each try recorded through the REST API: its state, and the reason a retry policy gave for how
it ended. The task logs show the decision the runtime took.
"""

from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http import HTTPStatus

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_TS_TASK_TIMEOUT = 900
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120
# The Dag processor needs a few parse intervals to report a file it refuses.
_IMPORT_ERROR_TIMEOUT = 300
_POLL_INTERVAL = 1

_DAG_ID = "ts_retry_policy"
_STUB_DAG_ID = "ts_retry_policy_stub"
_INVALID_DAG_ID = "ts_retry_policy_invalid"
_INVALID_DAG_FILE = "retry_policy_invalid.py"

_SECRET = "s3cr3t-value"
_VARIABLES = {
    # The Python policy fails a task when this has the value `off`.
    "retry_demo_flag": "on",
    # How often ``busy`` ran, which tells it when to stop failing.
    "retry_demo_busy_count": "0",
    # Sensitive by name, so the runtime masks it wherever it shows up.
    "retry_demo_secret_password": _SECRET,
}

_DECISION = "Retry policy decision"
_RESCHEDULED = "Retry policy rescheduled the task"
_LIMIT_REACHED = "Reschedule limit reached"
_BOUNDED_REASON = "Reschedule limit reached (max_reschedules=2): still busy"


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: list[dict]
    # Every state each task instance showed while the run went on, as the polling saw it.
    seen: dict[str, set[str]] = field(default_factory=dict)

    @property
    def states(self) -> dict[str, str]:
        return {ti["task_id"]: ti["state"] for ti in self.tis}

    def tries(self, task_id: str) -> list[dict]:
        """Every try of the task, oldest first. The last one is the task instance itself."""
        return self.client.get_task_instance_tries(self.dag_id, self.run_id, task_id)

    def reasons(self, task_id: str) -> list[str | None]:
        """The reason each try ended with, as a retry policy gave it. ``None`` where none did."""
        return [attempt["state_reason"] for attempt in self.tries(task_id)]

    def xcom(self, task_id: str):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value"
        )["value"]

    def ti(self, task_id: str) -> dict:
        (found,) = [ti for ti in self.tis if ti["task_id"] == task_id]
        return found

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


def _events(records: list[dict], text: str) -> list[dict]:
    return [record for record in records if text in str(record.get("event", ""))]


def _moment(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _gap_between_tries(attempts: list[dict]) -> float:
    """Seconds from the end of the first try to the start of the second."""
    return (_moment(attempts[1]["start_date"]) - _moment(attempts[0]["end_date"])).total_seconds()


def _trigger(client: AirflowClient, dag_id: str) -> str:
    client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    client.un_pause_dag(dag_id)
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]


def _follow(client: AirflowClient, dag_id: str, run_id: str) -> _Run:
    """Poll the run until it ends, and note every state each task instance shows on the way."""
    seen: dict[str, set[str]] = defaultdict(set)
    deadline = time.monotonic() + _TS_TASK_TIMEOUT
    while True:
        # The state first, so the task instances read next are the final ones when the run has ended.
        state = client.get_dag_run(dag_id=dag_id, run_id=run_id)["state"]
        tis = client.get_task_instances(dag_id=dag_id, run_id=run_id)["task_instances"]
        for ti in tis:
            seen[ti["task_id"]].add(ti["state"])
        if state in {"success", "failed"}:
            return _Run(client, dag_id, run_id, state, tis, dict(seen))
        if time.monotonic() > deadline:
            raise TimeoutError(f"Run {run_id} of {dag_id} did not end within {_TS_TASK_TIMEOUT} seconds.")
        time.sleep(_POLL_INTERVAL)


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    client = AirflowClient()
    for key, value in _VARIABLES.items():
        client.set_variable(key, value)
    return client


@pytest.fixture(scope="module")
def run(client: AirflowClient) -> _Run:
    return _follow(client, _DAG_ID, _trigger(client, _DAG_ID))


@pytest.fixture(scope="module")
def stub_run(client: AirflowClient) -> _Run:
    return _follow(client, _STUB_DAG_ID, _trigger(client, _STUB_DAG_ID))


# Dag definition: what each task ended with.


def test_the_summary_runs_after_tasks_failed(run):
    assert run.state == "success", run.states
    assert run.states == {
        "flaky_rules": "success",
        "auth_fail": "failed",
        "mask_reason": "failed",
        "fail_fast": "failed",
        "busy": "success",
        "bounded": "failed",
        "opt_out": "failed",
        "py_policy": "success",
        "llm_policy": "failed",
        "summary": "success",
    }
    assert run.xcom("summary") == "done"


def test_the_tries_each_task_made(run):
    tries = {ti["task_id"]: ti["try_number"] for ti in run.tis}

    assert tries == {
        "flaky_rules": 3,
        "auth_fail": 1,
        "mask_reason": 1,
        "fail_fast": 1,
        "busy": 1,
        "bounded": 2,
        "opt_out": 2,
        "py_policy": 2,
        "llm_policy": tries["llm_policy"],
        "summary": 1,
    }
    # What the model decides is up to it, so the task retries once or fails at once.
    assert tries["llm_policy"] in {1, 2}


# SDK rules in the Dag's chain.


def test_a_rule_retries_after_its_own_delay_with_its_own_reason(run):
    attempts = run.tries("flaky_rules")

    assert [attempt["state_reason"] for attempt in attempts] == ["RetryRules: rate limited"] * 2 + [None]
    assert run.xcom("flaky_rules") == "ok"
    # The rule waits 4 seconds, where the task's retry_delay is 1.
    assert 3.5 <= _gap_between_tries(attempts) < 60
    assert [r["action"] for r in _events(run.log("flaky_rules"), _DECISION)] == ["retry"]


def test_a_fail_decision_skips_the_remaining_retries(run):
    records = run.log("auth_fail")

    assert run.reasons("auth_fail") == ["RetryRules: bad credentials"]
    assert [r["action"] for r in _events(records, _DECISION)] == ["fail"]
    assert run.ti("auth_fail")["max_tries"] == 3


def test_the_secret_in_an_error_never_reaches_the_reason_or_the_log(run):
    records = run.log("mask_reason")

    # A function policy puts the error text in its reason, and the error text carries the secret.
    assert run.reasons("mask_reason") == ["rejected: bad key ***"]
    assert _SECRET not in str(records)
    assert _SECRET not in str(_events(run.log("auth_fail"), "Task failed"))


# Where the Dag's chain does not apply.


def test_fail_task_error_fails_the_task_without_asking_its_policy(run):
    records = run.log("fail_fast")

    assert run.reasons("fail_fast") == [None]
    assert _events(records, "Task failed")
    # The task's own policy throws, so the log shows it if it ran.
    assert not _events(records, "Retry policy")


def test_a_task_opts_out_of_the_dag_policy_with_none(run):
    first, second = (run.log("opt_out", try_number=n) for n in (1, 2))

    assert run.reasons("opt_out") == [None, None]
    assert not _events(first, "Retry policy")
    assert not _events(second, "Retry policy")


# Reschedule decisions.


def test_a_reschedule_does_not_use_a_retry(run):
    records = run.log("busy")

    assert "up_for_reschedule" in run.seen["busy"]
    assert "up_for_retry" not in run.seen["busy"]
    assert run.reasons("busy") == [None]
    assert run.xcom("busy") == 2
    assert run.client.get_variable("retry_demo_busy_count")["value"] == "3"
    assert [r["reschedule_count"] for r in _events(records, _RESCHEDULED)] == [0, 1]
    assert {r["max_reschedules"] for r in _events(records, _RESCHEDULED)} == {5}


def test_a_reschedule_limit_hands_the_task_to_the_standard_retry_logic(run):
    assert run.reasons("bounded") == [_BOUNDED_REASON, _BOUNDED_REASON]
    for try_number in (1, 2):
        records = run.log("bounded", try_number=try_number)
        # The count starts again with each try.
        assert [r["reschedule_count"] for r in _events(records, _RESCHEDULED)] == [0, 1]
        assert len(_events(records, _LIMIT_REACHED)) == 1


# A Python policy.


def test_a_python_policy_in_the_chain_decides_when_no_rule_matches(run):
    attempts = run.tries("py_policy")

    # The language and the error type come from the error the TypeScript task threw. The flag is a Variable
    # the policy read in the Python process, and `max_tries` is the task's `retries`.
    assert attempts[0]["state_reason"] == (
        "StatusPolicy: typescript:UpstreamError try 1/2 flag=on (after RetryRules: no decision)"
    )
    assert attempts[1]["state_reason"] is None
    assert run.xcom("py_policy") == "ok"
    # The policy waits 3 seconds, where the task's retry_delay is 1.
    assert 2.5 <= _gap_between_tries(attempts) < 60


def test_a_provider_policy_decides_on_an_error_from_a_typescript_task(run):
    records = run.log("llm_policy")

    # The model is `test`, so what it answers is not the point: a decision came back with a reason, rather
    # than the evaluation failing and leaving the task to its own retries.
    assert run.reasons("llm_policy")[0]
    assert _events(records, _DECISION)
    assert not _events(records, "retry policy request failed")


# Python Dag with stub TaskHandler.


def test_a_stub_task_retries_by_its_retries_only(stub_run):
    assert stub_run.state == "success", stub_run.states
    assert stub_run.states == {"flaky": "success", "untyped_options": "success"}
    assert stub_run.reasons("flaky") == [None, None]
    assert stub_run.xcom("flaky") == "ok"


def test_a_handler_refuses_a_retry_policy_from_untyped_code(stub_run):
    message = stub_run.xcom("untyped_options")

    assert "takes no retry policy" in message
    assert "@task.stub task cannot declare a retry policy" in message


def test_a_stub_task_with_its_own_retry_policy_is_an_import_error(client):
    deadline = time.monotonic() + _IMPORT_ERROR_TIMEOUT
    while True:
        errors = [e for e in client.list_import_errors() if _INVALID_DAG_FILE in e["filename"]]
        if errors or time.monotonic() > deadline:
            break
        time.sleep(3)

    assert errors, f"no import error for {_INVALID_DAG_FILE}"
    assert "@task.stub does not support `retry_policy`" in errors[0]["stack_trace"]
    with pytest.raises(requests.HTTPError) as exc_info:
        client.get_dag(_INVALID_DAG_ID)
    assert exc_info.value.response.status_code == HTTPStatus.NOT_FOUND
