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
End-to-end tests of resumable jobs in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_resumable.py -xvs

``ts-sdk/example/src/features/resumable.ts`` declares ``ts_resumable``. Two of its tasks run an AWS Glue job on the
stack's moto server and kill their Node process on the first try, so the retry has to find the job again. Two
more run a background LLM job on the mock server, which fails the first job of each prompt, and the last one
sets ``durable: false``. ``ts_resumable_stub`` is a Python Dag whose stub task runs the same Glue job from a
handler.

The tests read the task state store, the durable execution record the logs banner shows, the task logs, and the
jobs that moto and the mock server hold.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import UTC, datetime
from http import HTTPStatus

import pytest
import requests

from airflow_e2e_tests.constants import MOCK_LLM_URL, MOTO_ENDPOINT_URL
from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient, get_moto_glue_client

_TS_TASK_TIMEOUT = 600
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120

_DAG_ID = "ts_resumable"
_STUB_DAG_ID = "ts_resumable_stub"
_STUB_TASK_ID = "glue_reconnect_stub"

_GLUE_JOBS = {
    "glue_reconnect": "resumable-demo-a",
    "glue_already_succeeded": "resumable-demo-b",
    _STUB_TASK_ID: "resumable-demo-stub",
}
_TASKS = [
    "glue_reconnect",
    "glue_already_succeeded",
    "ai_background_resume",
    "ai_background_resubmit",
    "not_durable",
]

_ID_KEY_GLUE = "glue_job_run_id"
_ID_KEY_LLM = "llm_response_id"
_DURABLE_KEY = "__airflow_durable__"

# Moto moves a Glue job run one state per read. Left to itself it shows a run as SUCCEEDED at its first read.
_MOTO_TRANSITION_URL = f"{MOTO_ENDPOINT_URL}/moto-api/state-manager/set-transition"


def _set_glue_transition(transition: dict) -> None:
    response = requests.post(
        _MOTO_TRANSITION_URL, json={"model_name": "glue::job_run", "transition": transition}, timeout=30
    )
    response.raise_for_status()


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: dict[str, dict]

    def try_number(self, task_id: str) -> int:
        return self.tis[task_id]["try_number"]

    def xcom(self, task_id: str):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value"
        )["value"]

    def stored(self, task_id: str, key: str):
        return self.client.get_task_state_store(
            dag_id=self.dag_id, run_id=self.run_id, task_id=task_id, key=key
        )["value"]

    def stored_keys(self, task_id: str) -> list[str]:
        body = self.client.get_task_state_store(dag_id=self.dag_id, run_id=self.run_id, task_id=task_id)
        return [entry["key"] for entry in body["task_state_store"]]

    def tries(self, task_id: str) -> list[dict]:
        """What each try did with the job, oldest first, as the logs banner reads it."""
        body = self.client.get_durable_execution(self.dag_id, self.run_id, task_id)
        return sorted(body["tries"], key=lambda entry: entry["try_number"])

    def log(self, task_id: str, try_number: int, until: str) -> str:
        """The log of one try, once it shows ``until``."""
        deadline = time.monotonic() + _LOG_FETCH_TIMEOUT
        while True:
            resp = self.client.get_task_logs(
                dag_id=self.dag_id, run_id=self.run_id, task_id=task_id, try_number=try_number
            )
            text = "\n".join(str(entry) for entry in resp.get("content", []) if isinstance(entry, dict))
            if until in text or time.monotonic() > deadline:
                return text
            time.sleep(3)


def _trigger(client: AirflowClient, dag_id: str) -> str:
    client.un_pause_dag(dag_id)
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]


def _finish(client: AirflowClient, dag_id: str, run_id: str) -> _Run:
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_TS_TASK_TIMEOUT)
    listing = client.get_task_instances(dag_id=dag_id, run_id=run_id)
    assert len(listing["task_instances"]) == listing["total_entries"], "the listing is paged"
    tis = {ti["task_id"]: ti for ti in listing["task_instances"]}
    return _Run(client=client, dag_id=dag_id, run_id=run_id, state=state, tis=tis)


def _glue_run_ids(glue, job_name: str) -> set[str]:
    try:
        return {run["Id"] for run in glue.get_job_runs(JobName=job_name)["JobRuns"]}
    except glue.exceptions.EntityNotFoundException:
        return set()


def _llm_jobs(run: _Run, text: str) -> list[dict]:
    """The jobs this Dag run sent to the mock server for the prompt ``text``, oldest first."""
    response = requests.get(f"{MOCK_LLM_URL}/_jobs", timeout=30)
    response.raise_for_status()
    return [job for job in response.json() if run.run_id in job["input"] and text in job["input"]]


@pytest.fixture(scope="module")
def glue_steps():
    _set_glue_transition({"progression": "manual", "times": 1})
    yield
    _set_glue_transition({"progression": "immediate"})


@pytest.fixture(scope="module")
def glue():
    return get_moto_glue_client()


@pytest.fixture(scope="module")
def glue_runs_before(glue, glue_steps) -> dict[str, set[str]]:
    """The Glue job runs that exist before the Dags run, so the tests can tell which ones the Dags started."""
    return {job_name: _glue_run_ids(glue, job_name) for job_name in _GLUE_JOBS.values()}


@pytest.fixture(scope="module")
def client(glue_steps) -> AirflowClient:
    client = AirflowClient()
    for dag_id in (_DAG_ID, _STUB_DAG_ID):
        client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    return client


@pytest.fixture(scope="module")
def runs(client: AirflowClient, glue_runs_before) -> dict[str, _Run]:
    """One finished run of each Dag; the runs go in parallel."""
    run_ids = {dag_id: _trigger(client, dag_id) for dag_id in (_DAG_ID, _STUB_DAG_ID)}
    return {dag_id: _finish(client, dag_id, run_id) for dag_id, run_id in run_ids.items()}


@pytest.fixture(scope="module")
def run(runs) -> _Run:
    return runs[_DAG_ID]


@pytest.fixture(scope="module")
def stub_run(runs) -> _Run:
    return runs[_STUB_DAG_ID]


def _new_glue_run(glue, glue_runs_before, task_id: str) -> str:
    """The one job run a task started, so a retry that submitted again would show as two."""
    job_name = _GLUE_JOBS[task_id]
    started = _glue_run_ids(glue, job_name) - glue_runs_before[job_name]
    assert len(started) == 1, f"{job_name} started {sorted(started)}"
    return next(iter(started))


@pytest.mark.parametrize(
    ("dag_id", "tasks"),
    [
        pytest.param(_DAG_ID, _TASKS, id="a Dag definition"),
        pytest.param(_STUB_DAG_ID, [_STUB_TASK_ID], id="a Python Dag with a stub task"),
    ],
)
def test_every_task_succeeds(runs, dag_id, tasks):
    run = runs[dag_id]

    assert {task_id: ti["state"] for task_id, ti in run.tis.items()} == dict.fromkeys(tasks, "success")
    assert run.state == "success"


def test_a_task_that_crashed_or_failed_runs_a_second_try(run, stub_run):
    tries = {task_id: run.try_number(task_id) for task_id in _TASKS}

    assert tries == {
        "glue_reconnect": 2,
        "glue_already_succeeded": 2,
        "ai_background_resume": 2,
        "ai_background_resubmit": 2,
        "not_durable": 1,
    }
    assert stub_run.try_number(_STUB_TASK_ID) == 2


def test_a_retry_reconnects_to_the_glue_job_the_crashed_try_started(run, glue, glue_runs_before):
    job_run_id = _new_glue_run(glue, glue_runs_before, "glue_reconnect")

    assert run.stored("glue_reconnect", _ID_KEY_GLUE) == job_run_id
    assert run.xcom("glue_reconnect") == {"jobRunId": job_run_id, "state": "SUCCEEDED"}
    retry_log = run.log("glue_reconnect", 2, until="Reconnecting to existing job")
    assert "Reconnecting to existing job" in retry_log
    assert job_run_id in retry_log
    assert "started Glue job run" not in retry_log


def test_a_retry_takes_the_result_of_a_glue_job_that_already_succeeded(run, glue, glue_runs_before):
    job_run_id = _new_glue_run(glue, glue_runs_before, "glue_already_succeeded")

    assert run.stored("glue_already_succeeded", _ID_KEY_GLUE) == job_run_id
    assert run.xcom("glue_already_succeeded") == {"jobRunId": job_run_id, "state": "SUCCEEDED"}
    retry_log = run.log("glue_already_succeeded", 2, until="Job already completed successfully")
    assert "Job already completed successfully, skipping resubmission" in retry_log
    assert "started Glue job run" not in retry_log


def test_the_record_of_a_reconnect_has_both_tries(run, glue, glue_runs_before):
    job_run_id = _new_glue_run(glue, glue_runs_before, "glue_reconnect")

    submitted, reconnected = run.tries("glue_reconnect")

    assert submitted["try_number"] == 1
    assert submitted["decision"] == "submitted"
    assert submitted["external_id"] == job_run_id
    assert submitted["status"] is None
    assert submitted["saved_seconds"] is None
    assert submitted["submitted_at"] is not None
    assert reconnected["try_number"] == 2
    assert reconnected["decision"] == "reconnected"
    assert reconnected["external_id"] == job_run_id
    assert reconnected["status"] == "success"
    assert reconnected["saved_seconds"] >= 0
    assert reconnected["submitted_at"] == submitted["submitted_at"]


def test_the_record_of_a_succeeded_job_skips_the_wait(run, glue, glue_runs_before):
    job_run_id = _new_glue_run(glue, glue_runs_before, "glue_already_succeeded")

    submitted, skipped = run.tries("glue_already_succeeded")

    assert (submitted["try_number"], submitted["decision"]) == (1, "submitted")
    assert (skipped["try_number"], skipped["decision"]) == (2, "already_succeeded")
    assert skipped["external_id"] == submitted["external_id"] == job_run_id
    assert skipped["status"] == "success"
    assert skipped["saved_seconds"] is None


def test_the_endpoint_serves_the_record_the_helper_keeps_in_the_task_state_store(run):
    def summary(tries: list[dict]) -> list[tuple]:
        ordered = sorted(tries, key=lambda entry: entry["try_number"])
        return [(entry["try_number"], entry["decision"], entry["external_id"]) for entry in ordered]

    stored = run.stored("glue_reconnect", _DURABLE_KEY)

    assert summary(stored["tries"]) == summary(run.tries("glue_reconnect"))
    assert len(stored["tries"]) == 2


def test_a_failed_llm_job_resumes_under_the_same_id(run):
    (job,) = _llm_jobs(run, "summarise the quarter")

    assert (job["attempts"], job["status"]) == (2, "completed")
    assert run.stored("ai_background_resume", _ID_KEY_LLM) == job["id"]
    assert run.xcom("ai_background_resume") == {"id": job["id"], "text": f"echo: {job['input']}"}
    first_try_log = run.log("ai_background_resume", 1, until="failed")
    assert f"LLM job {job['id']} failed" in first_try_log
    retry_log = run.log("ai_background_resume", 2, until="Resuming failed job")
    assert "Resuming failed job from where it stopped" in retry_log


def test_the_record_of_a_resumed_job_keeps_the_id(run):
    (job,) = _llm_jobs(run, "summarise the quarter")

    submitted, resumed = run.tries("ai_background_resume")

    assert (submitted["try_number"], submitted["decision"]) == (1, "submitted")
    assert (resumed["try_number"], resumed["decision"]) == (2, "resumed")
    assert submitted["external_id"] == resumed["external_id"] == job["id"]
    assert resumed["status"] == "success"
    assert "previous_external_id" not in resumed or resumed["previous_external_id"] is None


def test_a_failed_llm_job_that_cannot_resume_is_submitted_again(run):
    first, second = _llm_jobs(run, "draft the email")

    assert (first["attempts"], first["status"]) == (1, "failed")
    assert (second["attempts"], second["status"]) == (1, "completed")
    assert run.stored("ai_background_resubmit", _ID_KEY_LLM) == second["id"]
    assert run.xcom("ai_background_resubmit") == {"id": second["id"], "text": f"echo: {second['input']}"}
    retry_log = run.log("ai_background_resubmit", 2, until="Prior job in terminal state")
    assert "Prior job in terminal state, resubmitting fresh" in retry_log


def test_the_record_of_a_resubmitted_job_names_the_job_it_replaced(run):
    first, second = _llm_jobs(run, "draft the email")

    submitted, resubmitted = run.tries("ai_background_resubmit")

    assert (submitted["try_number"], submitted["decision"]) == (1, "submitted")
    assert submitted["external_id"] == first["id"]
    assert (resubmitted["try_number"], resubmitted["decision"]) == (2, "resubmitted")
    assert resubmitted["external_id"] == second["id"]
    assert resubmitted["previous_external_id"] == first["id"]
    assert resubmitted["status"] is None


def test_a_task_that_is_not_durable_keeps_no_job_id_and_no_record(run):
    (job,) = _llm_jobs(run, "say hello")

    assert job["status"] == "completed"
    assert run.xcom("not_durable") == {"id": job["id"], "text": f"echo: {job['input']}"}
    assert run.stored_keys("not_durable") == []
    assert run.tries("not_durable") == []
    with pytest.raises(requests.HTTPError) as raised:
        run.stored("not_durable", _DURABLE_KEY)
    assert raised.value.response.status_code == HTTPStatus.NOT_FOUND


def test_a_stub_task_reconnects_like_a_task_of_a_dag_definition(stub_run, glue, glue_runs_before):
    job_run_id = _new_glue_run(glue, glue_runs_before, _STUB_TASK_ID)

    assert stub_run.stored(_STUB_TASK_ID, _ID_KEY_GLUE) == job_run_id
    assert stub_run.xcom(_STUB_TASK_ID) == {"jobRunId": job_run_id, "state": "SUCCEEDED"}
    submitted, reconnected = stub_run.tries(_STUB_TASK_ID)
    assert (submitted["try_number"], submitted["decision"], submitted["external_id"]) == (
        1,
        "submitted",
        job_run_id,
    )
    assert (reconnected["try_number"], reconnected["decision"], reconnected["external_id"]) == (
        2,
        "reconnected",
        job_run_id,
    )
    retry_log = stub_run.log(_STUB_TASK_ID, 2, until="Reconnecting to existing job")
    assert "Reconnecting to existing job" in retry_log
