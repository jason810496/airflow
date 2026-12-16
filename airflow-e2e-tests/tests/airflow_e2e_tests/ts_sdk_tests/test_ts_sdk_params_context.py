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
End-to-end tests of Dag params and the task context in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_params_context.py -xvs

``ts-sdk/example/src/features/params-context.ts`` declares ``ts_params_context`` with Dag and task params.
Its tasks return what the task context and the resolved params hold, and read and set the Dag run note.
``ts_params_allowed_run_types`` accepts scheduled runs only. ``ts_params_context_stub`` is a Python Dag whose
stub task reads its params in a TypeScript TaskHandler.

The runs happen in order: a first run, a run whose task params are invalid, then a second run that reads the
first one as its previous successful run.
"""

from __future__ import annotations

import ast
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from http import HTTPStatus

import pytest
import requests

from airflow_e2e_tests.constants import AIRFLOW_WWW_USER_USERNAME
from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_TS_TASK_TIMEOUT = 600
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120

_DAG_ID = "ts_params_context"
_RUN_TYPES_DAG_ID = "ts_params_allowed_run_types"
_STUB_DAG_ID = "ts_params_context_stub"

# The runtime reports instants in milliseconds, the API in microseconds.
_TIME_TOLERANCE = timedelta(milliseconds=1)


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

    def dag_run(self) -> dict:
        return self.client.get_dag_run(dag_id=self.dag_id, run_id=self.run_id)

    def logs(self, task_id: str) -> str:
        deadline = time.monotonic() + _LOG_FETCH_TIMEOUT
        while True:
            resp = self.client.get_task_logs(dag_id=self.dag_id, run_id=self.run_id, task_id=task_id)
            text = "\n".join(str(entry) for entry in resp.get("content", []))
            if text.strip() or time.monotonic() > deadline:
                return text
            time.sleep(3)


def _parse(instant: str) -> datetime:
    return datetime.fromisoformat(instant.replace("Z", "+00:00"))


def _trigger_and_wait(client: AirflowClient, dag_id: str, conf: dict) -> _Run:
    run_id = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat(), "conf": conf})[
        "dag_run_id"
    ]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_TS_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return _Run(
        client=client,
        dag_id=dag_id,
        run_id=run_id,
        state=state,
        ti_states={ti["task_id"]: ti["state"] for ti in tis},
    )


def _rejected(client: AirflowClient, dag_id: str, conf: dict) -> requests.Response:
    with pytest.raises(requests.HTTPError) as exc_info:
        client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat(), "conf": conf})
    return exc_info.value.response


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    client = AirflowClient()
    for dag_id in (_DAG_ID, _RUN_TYPES_DAG_ID, _STUB_DAG_ID):
        client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    return client


@pytest.fixture(scope="module")
def first_run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _DAG_ID, {"owner": "alice", "days": 3, "note": "first run"})


@pytest.fixture(scope="module")
def invalid_task_param_run(client: AirflowClient, first_run: _Run) -> _Run:
    """The server checks Dag params only, so a bad task param fails the task and not the trigger."""
    return _trigger_and_wait(client, _DAG_ID, {"owner": "alice", "limit": "many"})


@pytest.fixture(scope="module")
def second_run(client: AirflowClient, invalid_task_param_run: _Run) -> _Run:
    return _trigger_and_wait(client, _DAG_ID, {"owner": "alice"})


@pytest.fixture(scope="module")
def stub_run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _STUB_DAG_ID, {"owner": "alice"})


def test_the_dag_serializes_its_settings(client):
    details = client.get_dag_details(_DAG_ID)
    params = details["params"]

    assert set(params) == {"region", "days", "owner", "note"}
    assert params["region"]["value"] == "us"
    assert params["region"]["schema"] == {"enum": ["us", "eu"]}
    assert params["days"]["value"] == 7
    assert params["days"]["description"] == "Days to report"
    assert params["days"]["schema"] == {"type": "integer", "minimum": 1}
    # A required param has no default, which the API reports as null.
    assert params["owner"]["value"] is None
    assert params["owner"]["schema"] == {"type": "string"}
    assert details["owner_links"] == {
        "airflow": "https://airflow.apache.org",
        "data-team": "https://example.com/data-team",
    }
    assert sorted(details["allowed_run_types"]) == ["manual", "scheduled"]
    assert details["rerun_with_latest_version"] is True


def test_a_trigger_without_a_required_param_is_rejected(client):
    response = _rejected(client, _DAG_ID, {})

    assert response.status_code == HTTPStatus.BAD_REQUEST
    assert "owner" in response.json()["detail"]


def test_a_trigger_that_breaks_a_param_schema_is_rejected(client):
    response = _rejected(client, _DAG_ID, {"owner": "alice", "days": 0})

    assert response.status_code == HTTPStatus.BAD_REQUEST
    assert "days" in response.json()["detail"]


def test_a_manual_trigger_is_rejected_when_the_dag_allows_scheduled_runs_only(client):
    response = _rejected(client, _RUN_TYPES_DAG_ID, {})

    assert response.status_code == HTTPStatus.BAD_REQUEST
    assert "does not allow manual runs" in response.json()["detail"]


def test_the_first_run_succeeded(first_run):
    assert first_run.state == "success", first_run.ti_states
    assert set(first_run.ti_states.values()) == {"success"}


def test_the_context_exposes_the_task_instance_and_the_dag_run(first_run):
    context = first_run.xcom("show_context")
    dag_run = first_run.dag_run()

    assert context["dagId"] == _DAG_ID
    assert context["runId"] == first_run.run_id
    assert context["taskId"] == "show_context"
    assert context["mapIndex"] == -1
    assert context["tryNumber"] == 1
    assert context["maxTries"] == 2
    assert context["runType"] == "manual"
    assert context["clearNumber"] == 0
    assert context["partitionKey"] is None
    assert context["partitionDate"] is None
    assert context["triggeringUserName"] == AIRFLOW_WWW_USER_USERNAME
    assert context["sameRun"] is True
    assert context["frozen"] is True

    started = _parse(context["startDate"])
    assert _parse(dag_run["start_date"]) - _TIME_TOLERANCE <= started <= _parse(dag_run["end_date"])
    assert abs(_parse(context["dagRunStartDate"]) - _parse(dag_run["start_date"])) < _TIME_TOLERANCE


def test_a_task_param_overrides_the_dag_param_of_the_same_name(first_run):
    # `region` is "us" on the Dag and "eu" on the task; `days` and `owner` come from the trigger.
    assert first_run.xcom("show_params") == {
        "region": "eu",
        "days": 3,
        "owner": "alice",
        "note": "first run",
        "dryRun": False,
        "viaCtx": 3,
    }


def test_a_task_param_default_applies_when_the_trigger_leaves_it_out(first_run):
    assert first_run.xcom("typed_limit") == 5


def test_a_task_carries_its_executor_config(first_run):
    tis = first_run.client.get_task_instances(dag_id=_DAG_ID, run_id=first_run.run_id)["task_instances"]
    executor_config = {ti["task_id"]: ti["executor_config"] for ti in tis}

    assert ast.literal_eval(executor_config["show_params"]) == {"resources": {"cpu": 2}, "labels": ["a", "b"]}
    assert ast.literal_eval(executor_config["show_context"]) == {}


def test_a_task_sets_the_dag_run_note(first_run):
    assert first_run.dag_run()["note"] == "first run"
    # The note is a snapshot taken when the task starts, before the task set it.
    assert first_run.xcom("prev_and_note")["noteAtStart"] is None


def test_a_task_param_that_breaks_its_schema_fails_before_the_task_runs(invalid_task_param_run):
    run = invalid_task_param_run

    assert run.state == "failed"
    assert run.ti_states["typed_limit"] == "failed"
    assert run.ti_states["show_params"] == "success"
    logs = run.logs("typed_limit")
    assert "Invalid params" in logs
    assert "limit" in logs


def test_the_previous_successful_run_skips_a_failed_run(first_run, invalid_task_param_run, second_run):
    assert second_run.state == "success", second_run.ti_states
    previous = second_run.xcom("prev_and_note")
    first = first_run.dag_run()

    assert abs(_parse(previous["previousEnd"]) - _parse(first["end_date"])) < _TIME_TOLERANCE
    assert abs(_parse(previous["previousStart"]) - _parse(first["start_date"])) < _TIME_TOLERANCE
    assert previous["noteAtStart"] is None


def test_the_note_of_a_run_without_a_note_param_says_it_found_a_previous_run(first_run, second_run):
    assert second_run.dag_run()["note"] == "first=false"
    assert first_run.dag_run()["note"] == "first run"


def test_a_stub_task_reads_the_resolved_params(stub_run):
    assert stub_run.state == "success", stub_run.ti_states
    # A Python Dag keeps its Python param names, so `dry_run` is not renamed to `dryRun`.
    assert stub_run.xcom("stub_params") == {"region": "us", "owner": "alice", "dry_run": False}


def test_clearing_a_task_counts_the_clear_and_the_try(client, second_run):
    client.clear_task_instances(_DAG_ID, second_run.run_id, task_ids=["show_context"])
    state = client.wait_for_dag_run(dag_id=_DAG_ID, run_id=second_run.run_id, timeout=_TS_TASK_TIMEOUT)

    assert state == "success"
    context = second_run.xcom("show_context")
    assert context["clearNumber"] == 1
    assert context["tryNumber"] == 2
