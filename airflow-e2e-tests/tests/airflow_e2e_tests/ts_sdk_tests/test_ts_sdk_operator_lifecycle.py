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
End-to-end tests of operator classes and their lifecycle in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_operator_lifecycle.py -xvs

``ts-sdk/example/src/features/operator-lifecycle.ts`` declares four Dags. ``ts_operator_lifecycle`` runs task
functions and operator classes, and renders template fields before ``preExecute``.
``ts_operator_lifecycle_errors`` fails in ``preExecute`` and in ``postExecute``. ``ts_operator_lifecycle_kill``
stops a task by its execution timeout and through the API, and ``onKill`` records what it saw.
``ts_operator_lifecycle_stub`` is a Python Dag whose stub tasks run TypeScript handlers.

Each hook writes an ``oplc_*`` Variable, and the runtime logs an ``Operator step`` line for every step it runs.
The tests read both to check what ran, and in which order.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from http import HTTPStatus
from typing import TypeVar

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_TS_TASK_TIMEOUT = 600
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120
# The supervisor learns that the API stopped a task at its next heartbeat.
_STOP_TIMEOUT = 180

_DAG_ID = "ts_operator_lifecycle"
_ERRORS_DAG_ID = "ts_operator_lifecycle_errors"
_KILL_DAG_ID = "ts_operator_lifecycle_kill"
_STUB_DAG_ID = "ts_operator_lifecycle_stub"

_SEED = "hello"

_T = TypeVar("_T")


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    ti_states: dict[str, str]

    def xcom(self, task_id: str):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value"
        ).get("value")

    def has_xcom(self, task_id: str) -> bool:
        try:
            self.xcom(task_id)
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == HTTPStatus.NOT_FOUND:
                return False
            raise
        return True

    def ds(self) -> str:
        """The date of the logical date, which ``{{ ds }}`` renders."""
        return self.client.get_dag_run(dag_id=self.dag_id, run_id=self.run_id)["logical_date"][:10]

    def task_instance(self, task_id: str) -> dict:
        tis = self.client.get_task_instances(dag_id=self.dag_id, run_id=self.run_id)["task_instances"]
        return next(ti for ti in tis if ti["task_id"] == task_id)

    def log_events(self, task_id: str, try_number: int = 1, until: str | None = None) -> list[dict]:
        """Wait for the log of a try, and for ``until`` to show in it when given, then return its entries."""
        deadline = time.monotonic() + _LOG_FETCH_TIMEOUT
        while True:
            resp = self.client.get_task_logs(
                dag_id=self.dag_id, run_id=self.run_id, task_id=task_id, try_number=try_number
            )
            entries = [entry for entry in resp.get("content", []) if isinstance(entry, dict)]
            text = "\n".join(str(entry) for entry in entries)
            if (until in text if until else text.strip()) or time.monotonic() > deadline:
                return entries
            time.sleep(3)

    def steps(self, task_id: str, try_number: int = 1, until: str | None = None) -> list[str]:
        """The lifecycle steps the runtime logged for a try of a task, in order."""
        return [
            entry["step"]
            for entry in self.log_events(task_id, try_number, until)
            if "Operator step" in str(entry.get("event")) and entry.get("task_id") == task_id
        ]

    def logs(self, task_id: str, try_number: int = 1, until: str | None = None) -> str:
        return "\n".join(str(entry) for entry in self.log_events(task_id, try_number, until))


def _wait_until(condition: Callable[[], _T | None], what: str, timeout: float = _TS_TASK_TIMEOUT) -> _T:
    deadline = time.monotonic() + timeout
    while True:
        value = condition()
        if value:
            return value
        if time.monotonic() > deadline:
            raise AssertionError(f"Timed out after {timeout} seconds waiting for {what}")
        time.sleep(2)


def _trigger(client: AirflowClient, dag_id: str) -> str:
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]


def _finish(client: AirflowClient, dag_id: str, run_id: str) -> _Run:
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_TS_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return _Run(
        client=client,
        dag_id=dag_id,
        run_id=run_id,
        state=state,
        ti_states={ti["task_id"]: ti["state"] for ti in tis},
    )


def _variable(client: AirflowClient, key: str) -> str:
    return client.get_variable(key)["value"]


def _json_variable(client: AirflowClient, key: str):
    return json.loads(_variable(client, key))


def _has_variable(client: AirflowClient, key: str) -> bool:
    try:
        client.get_variable(key)
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == HTTPStatus.NOT_FOUND:
            return False
        raise
    return True


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    client = AirflowClient()
    for dag_id in (_DAG_ID, _ERRORS_DAG_ID, _KILL_DAG_ID, _STUB_DAG_ID):
        client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    client.set_variable("oplc_seed", _SEED)
    return client


@pytest.fixture(scope="module")
def lifecycle_run(client: AirflowClient) -> _Run:
    return _finish(client, _DAG_ID, _trigger(client, _DAG_ID))


@pytest.fixture(scope="module")
def errors_run(client: AirflowClient) -> _Run:
    return _finish(client, _ERRORS_DAG_ID, _trigger(client, _ERRORS_DAG_ID))


@pytest.fixture(scope="module")
def stub_run(client: AirflowClient) -> _Run:
    return _finish(client, _STUB_DAG_ID, _trigger(client, _STUB_DAG_ID))


@pytest.fixture(scope="module")
def kill_run(client: AirflowClient) -> _Run:
    """
    Run ``sleeper``, which its execution timeout stops, and ``sleeper_stop``, which the API stops.

    ``sleeper_stop`` sleeps for two minutes, so the run only ends once the test marks it failed.
    """
    run_id = _trigger(client, _KILL_DAG_ID)

    def state(task_id: str) -> str | None:
        tis = client.get_task_instances(dag_id=_KILL_DAG_ID, run_id=run_id)["task_instances"]
        return next((ti["state"] for ti in tis if ti["task_id"] == task_id), None)

    _wait_until(lambda: state("sleeper_stop") == "running", "sleeper_stop to run")
    client.set_task_instance_state(_KILL_DAG_ID, run_id, "sleeper_stop", "failed")
    return _finish(client, _KILL_DAG_ID, run_id)


def test_the_dag_registers_its_operators_and_edges(client):
    tasks = {task["task_id"]: task for task in client.get_tasks(_DAG_ID)["tasks"]}

    assert tasks["scale"]["operator_name"] == "ScaleOperator"
    assert tasks["echo"]["operator_name"] == "EchoOperator"
    assert tasks["echo"]["template_fields"] == ["message", "stamp", "labels", "count"]
    assert tasks["scale"]["template_fields"] == []
    assert tasks["produce"]["downstream_task_ids"] == ["scale"]
    assert tasks["produce_text"]["downstream_task_ids"] == ["echo_upstream"]


def test_every_task_succeeds_but_the_one_with_a_bad_template(lifecycle_run):
    assert lifecycle_run.state == "failed"
    assert lifecycle_run.ti_states == {
        "produce": "success",
        "nothing": "success",
        "scale": "success",
        "echo": "success",
        "echo_var": "success",
        "produce_text": "success",
        "echo_upstream": "success",
        "bad_template": "failed",
    }


def test_an_operator_gets_the_result_of_an_upstream_task(lifecycle_run):
    assert lifecycle_run.xcom("produce") == 3
    assert lifecycle_run.xcom("scale") == 21


def test_a_task_that_returns_null_pushes_no_xcom(lifecycle_run):
    assert not lifecycle_run.has_xcom("nothing")


def test_the_hooks_run_in_order_on_one_operator_instance(client, lifecycle_run):
    assert _json_variable(client, "oplc_echo_phases") == ["pre", "execute", "post"]
    assert lifecycle_run.steps("echo") == ["bind", "render", "preExecute", "execute", "postExecute", "push"]


def test_the_template_fields_are_rendered_before_pre_execute(client, lifecycle_run):
    run_id = lifecycle_run.run_id
    expected = {
        "message": f"run={run_id}",
        "tag": "echo",
        "stamp": lifecycle_run.ds(),
        "labels": [f"run-{run_id}", "fixed"],
        "count": 3,
    }

    assert _variable(client, "oplc_echo_pre") == f"run={run_id}"
    assert _json_variable(client, "oplc_echo_pre_args") == expected
    assert lifecycle_run.xcom("echo") == f"echo:run={run_id}"


def test_the_rendered_values_are_stored_for_the_ui(lifecycle_run):
    run_id = lifecycle_run.run_id
    rendered = lifecycle_run.task_instance("echo")["rendered_fields"]

    # `count` is a template field, but a number holds no template, so it is not rendered or stored.
    assert rendered == {
        "message": f"run={run_id}",
        "stamp": lifecycle_run.ds(),
        "labels": [f"run-{run_id}", "fixed"],
    }


def test_a_template_reads_a_variable(client, lifecycle_run):
    assert lifecycle_run.xcom("echo_var") == f"echo:{_SEED}"
    assert _variable(client, "oplc_echo_var_pre") == _SEED
    assert lifecycle_run.task_instance("echo_var")["rendered_fields"] == {"message": _SEED}


def test_the_result_of_an_upstream_task_is_pulled_and_not_rendered(client, lifecycle_run):
    # `produce_text` returns text that looks like a template. The operator receives it as it is.
    assert lifecycle_run.xcom("produce_text") == "{{ run_id }}"
    assert lifecycle_run.xcom("echo_upstream") == "echo:{{ run_id }}"
    assert _variable(client, "oplc_echo_upstream_pre") == "{{ run_id }}"
    assert lifecycle_run.task_instance("echo_upstream")["rendered_fields"] == {}


def test_a_template_that_fails_to_render_fails_the_task_before_pre_execute(client, lifecycle_run):
    assert lifecycle_run.ti_states["bad_template"] == "failed"
    assert not _has_variable(client, "oplc_bad_pre")
    assert not lifecycle_run.has_xcom("bad_template")
    assert lifecycle_run.steps("bad_template") == ["bind", "render"]
    assert "'nope' is undefined" in lifecycle_run.logs("bad_template")


def test_a_failure_in_pre_execute_skips_execute_and_retries(client, errors_run):
    assert errors_run.state == "failed"
    ti = errors_run.task_instance("fail_pre")

    assert ti["state"] == "failed"
    assert ti["max_tries"] == 1
    assert ti["try_number"] == 2
    assert not _has_variable(client, "oplc_fail_pre_executed")
    assert not errors_run.has_xcom("fail_pre")
    for try_number in (1, 2):
        assert errors_run.steps("fail_pre", try_number) == ["bind", "preExecute"]
        assert "pre failed" in errors_run.logs("fail_pre", try_number)


def test_a_failure_in_post_execute_fails_the_task_without_a_result(errors_run):
    ti = errors_run.task_instance("fail_post")

    assert ti["state"] == "failed"
    assert ti["try_number"] == 1
    # `execute` returned a value, but the result is only pushed once `postExecute` succeeds.
    assert not errors_run.has_xcom("fail_post")
    assert errors_run.steps("fail_post") == ["bind", "execute", "postExecute"]
    assert "post failed" in errors_run.logs("fail_post")


def test_the_execution_timeout_aborts_the_task_and_calls_on_kill(client, kill_run):
    assert kill_run.ti_states["sleeper"] == "failed"
    logs = kill_run.logs("sleeper", until="Exiting after the task timed out")

    assert "Task timed out after 5 seconds" in logs
    assert "onKill" in kill_run.steps("sleeper")
    # `onKill` saw the signal aborted and the job id that `execute` set on the same instance.
    assert _json_variable(client, "oplc_killed") == {
        "jobId": "job-1",
        "aborted": True,
        "runId": kill_run.run_id,
    }


def test_stopping_the_task_through_the_api_calls_on_kill(client, kill_run):
    assert kill_run.ti_states["sleeper_stop"] == "failed"

    def recorded() -> dict | None:
        if not _has_variable(client, "oplc_killed_stop"):
            return None
        value = _json_variable(client, "oplc_killed_stop")
        return value if value["runId"] == kill_run.run_id else None

    record = _wait_until(recorded, "onKill to record the stopped task", timeout=_STOP_TIMEOUT)

    assert record == {"jobId": "job-1", "aborted": True, "runId": kill_run.run_id}
    logs = kill_run.logs("sleeper_stop", until="Task killed")
    assert "Abort signal received" in logs
    assert kill_run.steps("sleeper_stop") == ["bind", "execute", "onKill"]


def test_a_stub_task_runs_through_the_lifecycle_without_the_hooks(stub_run):
    assert stub_run.state == "success", stub_run.ti_states
    assert stub_run.xcom("stub_value") == {"answer": 42}
    assert not stub_run.has_xcom("stub_nothing")
    # A stub task has no template fields and no `preExecute` or `postExecute`.
    assert stub_run.steps("stub_value") == ["bind", "execute", "push"]
    assert stub_run.steps("stub_nothing") == ["bind", "execute"]
