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
End-to-end tests of Dag result tasks declared in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_dag_result.py -xvs

``ts-sdk/example/src/features/dag-result.ts`` declares ``ts_dag_result``, whose tasks ``total`` and ``labels``
set ``returnsDagResult``, and ``ts_dag_result_mapped``, whose mapped task ``square`` does. ``ts_dag_result_stub``
is a Python Dag whose ``@result`` stub task runs a TypeScript TaskHandler.
``dag-result-invalid.ts`` declares a result task that pushes no return value, which the Dag processor refuses.

Each run is read through ``GET /api/v2/dags/{dag_id}/dagRuns/{run_id}/wait``.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import UTC, datetime
from http import HTTPStatus

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_TS_TASK_TIMEOUT = 600
# The Dag processor needs a few parse intervals to report a file it refuses.
_IMPORT_ERROR_TIMEOUT = 300

_DAG_ID = "ts_dag_result"
_MAPPED_DAG_ID = "ts_dag_result_mapped"
_STUB_DAG_ID = "ts_dag_result_stub"
_INVALID_DAG_ID = "ts_dag_result_invalid"
_INVALID_BUNDLE_FILE = "dag-result-invalid.min.mjs"


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: list[dict]

    @property
    def ti_states(self) -> dict[str, str]:
        return {ti["task_id"]: ti["state"] for ti in self.tis}

    def result(self) -> dict:
        """The ``results`` of the ``wait`` endpoint: each result task's id mapped to its value."""
        answer = self.client.get_dag_run_result(self.dag_id, self.run_id)
        assert answer["state"] == "success", answer
        return answer.get("results", {})


def _trigger_and_wait(client: AirflowClient, dag_id: str) -> _Run:
    client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_TS_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return _Run(client=client, dag_id=dag_id, run_id=run_id, state=state, tis=tis)


def _wait_for_import_error(client: AirflowClient, file_name: str) -> list[dict]:
    deadline = time.monotonic() + _IMPORT_ERROR_TIMEOUT
    while True:
        errors = [error for error in client.list_import_errors() if file_name in error["filename"]]
        if errors or time.monotonic() > deadline:
            return errors
        time.sleep(3)


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    return AirflowClient()


@pytest.fixture(scope="module")
def run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _DAG_ID)


@pytest.fixture(scope="module")
def mapped_run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _MAPPED_DAG_ID)


@pytest.fixture(scope="module")
def stub_run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _STUB_DAG_ID)


def test_the_dag_run_succeeded(run):
    assert run.state == "success", run.ti_states
    assert set(run.ti_states.values()) == {"success"}


def test_wait_returns_every_result_task(run):
    # `total` sums [3, 5, 8]; `labels` counts the three rows.
    assert run.result() == {"total": 16, "labels": {"count": 3}}


def test_tasks_that_are_not_results_are_left_out(run):
    results = run.result()

    assert "extract" not in results
    assert "audit" not in results


def test_an_extra_xcom_of_a_result_task_is_not_the_result(run):
    debug_sum = run.client.get_xcom_value(
        dag_id=_DAG_ID, task_id="total", run_id=run.run_id, key="debug_sum"
    )["value"]

    assert debug_sum == 3
    assert run.result()["total"] == 16


def test_a_mapped_result_task_returns_one_value_per_instance(mapped_run):
    assert mapped_run.state == "success", mapped_run.ti_states
    map_indexes = sorted(ti["map_index"] for ti in mapped_run.tis if ti["task_id"] == "square")

    assert map_indexes == [0, 1, 2]
    # The values come in map index order.
    assert mapped_run.result() == {"square": [9, 25, 64]}


def test_the_stub_task_result_comes_from_the_python_marker(stub_run):
    assert stub_run.state == "success", stub_run.ti_states
    assert stub_run.result() == {"summarize": {"ok": True}}


def test_a_result_task_without_a_return_value_is_an_import_error(client):
    errors = _wait_for_import_error(client, _INVALID_BUNDLE_FILE)

    assert errors, f"no import error for {_INVALID_BUNDLE_FILE}"
    message = errors[0]["stack_trace"]
    assert "quiet" in message
    assert "is a Dag result but sets do_xcom_push to false" in message


def test_the_refused_dag_is_not_stored(client):
    with pytest.raises(requests.HTTPError) as exc_info:
        client.get_dag(_INVALID_DAG_ID)

    assert exc_info.value.response.status_code == HTTPStatus.NOT_FOUND
