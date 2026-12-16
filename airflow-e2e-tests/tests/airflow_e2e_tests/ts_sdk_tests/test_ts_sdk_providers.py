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
End-to-end tests of provider operators in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_providers.py -xvs

``ts-sdk/example/src/features/providers.ts`` declares ``ts_providers``. Its Python provider operators (Amazon,
Common AI and Standard) run on a Python worker, and its ``ts_*`` tasks use the TypeScript Amazon provider in the
Node runtime. ``ts_providers_python`` is a Python Dag whose ``py_*`` tasks run the same TypeScript provider through
``apache-airflow-providers-ts-amazon``, and ``ts_providers_python_unrouted`` forgets the queue of such a task.

The tests read the objects the Dags leave in the stack's moto server, the XComs, the task state store, and the
task logs, where the runtime records where each task ran.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import (
    AirflowClient,
    get_moto_redshift_data_client,
    get_moto_s3_client,
)

_TS_TASK_TIMEOUT = 600
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120

_DAG_ID = "ts_providers"
_PYTHON_DAG_ID = "ts_providers_python"
_UNROUTED_DAG_ID = "ts_providers_python_unrouted"
_DAG_IDS = [_DAG_ID, _PYTHON_DAG_ID, _UNROUTED_DAG_ID]

_BUCKET = "ts-providers-demo"

_RUNTIME_STARTED = "Coordinator runtime started"
_BUILT_FROM_RUN_CONTEXT = "Built provider operator from the run context"
_RESCHEDULING = "Sensor not done, rescheduling"
_SENSOR_DONE = "Success criteria met"
_UNROUTED_MESSAGE = (
    "is implemented in a Lang SDK. Set its queue to one that [sdk] queue_to_coordinator routes"
)

# The Python operator or sensor each task of ``ts_providers`` builds on a Python worker.
_PYTHON_PROVIDER_TASKS = {
    "make_bucket": "airflow.providers.amazon.aws.operators.s3.S3CreateBucketOperator",
    "write_report": "airflow.providers.amazon.aws.operators.s3.S3CreateObjectOperator",
    "list_reports": "airflow.providers.amazon.aws.operators.s3.S3ListOperator",
    "wait_report_key": "airflow.providers.amazon.aws.sensors.s3.S3KeySensor",
    "ask_llm": "airflow.providers.common.ai.operators.llm.LLMOperator",
    "redshift_resumable": "airflow.providers.amazon.aws.operators.redshift_data.RedshiftDataOperator",
    "wait_date": "airflow.providers.standard.sensors.date_time.DateTimeSensor",
    "wait_delta": "airflow.providers.standard.sensors.time_delta.TimeDeltaSensor",
}
# The tasks of ``ts_providers`` that run in the Node runtime.
_NODE_TASKS = [
    "build_report",
    "ts_write",
    "ts_wait",
    "ts_read",
    "ts_list",
    "ts_hook",
    "ts_pause",
    "ts_write_late",
    "ts_wait_late",
]


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: dict[str, dict]

    def xcom(self, task_id: str):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value"
        )["value"]

    def log(self, task_id: str, until: str) -> list[dict]:
        """The records of the first try, once one of them shows ``until``."""
        deadline = time.monotonic() + _LOG_FETCH_TIMEOUT
        while True:
            resp = self.client.get_task_logs(dag_id=self.dag_id, run_id=self.run_id, task_id=task_id)
            records = [entry for entry in resp.get("content", []) if isinstance(entry, dict)]
            if _events(records, until) or time.monotonic() > deadline:
                return records
            time.sleep(3)


def _events(records: list[dict], text: str) -> list[dict]:
    return [record for record in records if text in str(record.get("event", ""))]


def _trigger(client: AirflowClient, dag_id: str) -> str:
    client.un_pause_dag(dag_id)
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]


def _finish(client: AirflowClient, dag_id: str, run_id: str) -> _Run:
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_TS_TASK_TIMEOUT)
    listing = client.get_task_instances(dag_id=dag_id, run_id=run_id)
    assert len(listing["task_instances"]) == listing["total_entries"], "the listing is paged"
    tis = {ti["task_id"]: ti for ti in listing["task_instances"]}
    return _Run(client=client, dag_id=dag_id, run_id=run_id, state=state, tis=tis)


def _read_object(key: str) -> str:
    return get_moto_s3_client().get_object(Bucket=_BUCKET, Key=key)["Body"].read().decode()


@pytest.fixture(scope="module")
def runs() -> dict[str, _Run]:
    """One finished run of each Dag; the runs go in parallel."""
    client = AirflowClient()
    for dag_id in _DAG_IDS:
        client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    run_ids = {dag_id: _trigger(client, dag_id) for dag_id in _DAG_IDS}
    return {dag_id: _finish(client, dag_id, run_id) for dag_id, run_id in run_ids.items()}


@pytest.fixture(scope="module")
def run(runs) -> _Run:
    return runs[_DAG_ID]


@pytest.fixture(scope="module")
def python_run(runs) -> _Run:
    return runs[_PYTHON_DAG_ID]


@pytest.fixture(scope="module")
def unrouted_run(runs) -> _Run:
    return runs[_UNROUTED_DAG_ID]


def test_the_dag_run_succeeds(run):
    states = {task_id: ti["state"] for task_id, ti in run.tis.items()}
    assert run.state == "success", states
    assert set(states) == set(_PYTHON_PROVIDER_TASKS) | set(_NODE_TASKS)
    assert set(states.values()) == {"success"}


@pytest.mark.parametrize(("task_id", "classpath"), list(_PYTHON_PROVIDER_TASKS.items()))
def test_a_python_provider_task_is_built_and_run_on_a_python_worker(run, task_id, classpath):
    records = run.log(task_id, _BUILT_FROM_RUN_CONTEXT)

    # A sensor in reschedule mode builds the operator again on each try of its poke.
    assert {built["classpath"] for built in _events(records, _BUILT_FROM_RUN_CONTEXT)} == {classpath}
    assert not _events(records, _RUNTIME_STARTED)


@pytest.mark.parametrize("task_id", _NODE_TASKS)
def test_the_other_tasks_run_in_the_node_runtime(run, task_id):
    records = run.log(task_id, "Task succeeded")

    # A rescheduled sensor starts the runtime again on each poke.
    started = _events(records, _RUNTIME_STARTED)
    assert started
    assert all(task_id in record["registered_tasks"][_DAG_ID] for record in started)


def test_a_python_operator_writes_what_an_upstream_typescript_task_returned(run):
    key = f"runs/{run.run_id}.json"

    assert run.xcom("build_report") == '{"total":120}'
    assert _read_object(key) == '{"total":120}'
    assert run.xcom("list_reports") == [key]


def test_the_llm_operator_answers_with_the_offline_test_model(run):
    assert run.xcom("ask_llm") == "success (no tool calls)"


def test_the_redshift_statement_id_is_kept_in_the_task_state_store(run):
    store = run.client.get_task_state_store(
        dag_id=run.dag_id, run_id=run.run_id, task_id="redshift_resumable"
    )
    statement_id = run.client.get_task_state_store(
        dag_id=run.dag_id, run_id=run.run_id, task_id="redshift_resumable", key="redshift_statement_id"
    )["value"]

    assert [entry["key"] for entry in store["task_state_store"]] == ["redshift_statement_id"]
    assert run.xcom("redshift_resumable") == [statement_id]
    statement = get_moto_redshift_data_client().describe_statement(Id=statement_id)
    assert statement["QueryString"] == "select 1"
    assert run.tis["redshift_resumable"]["try_number"] == 1


def test_typescript_operators_write_read_and_list_s3_objects(run):
    key = f"ts/{run.run_id}.txt"

    assert _read_object(key) == "hello from ts"
    assert run.xcom("ts_read") == "hello from ts"
    assert run.xcom("ts_list") == [key]


def test_the_typescript_s3_hook_lists_the_keys_of_the_run(run):
    assert run.xcom("ts_hook") == 1


def test_a_typescript_sensor_reschedules_until_the_key_exists(run):
    records = run.log("ts_wait_late", _SENSOR_DONE)

    assert len(_events(records, _RESCHEDULING)) >= 2
    assert _events(records, _SENSOR_DONE)
    assert run.tis["ts_wait_late"]["try_number"] == 1
    assert _read_object(f"late/{run.run_id}.txt") == "late"


def test_the_python_dag_runs_the_typescript_provider_in_the_provider_runner(python_run):
    states = {task_id: ti["state"] for task_id, ti in python_run.tis.items()}
    assert python_run.state == "success", states
    assert states == dict.fromkeys(["make_bucket", "py_write", "py_wait", "py_list", "py_read"], "success")

    for task_id in ("py_write", "py_wait", "py_list"):
        records = python_run.log(task_id, "Task succeeded")
        # No bundle declares these tasks, so the runner starts with none of them registered.
        (started,) = _events(records, _RUNTIME_STARTED)
        assert started["registered_tasks"] == {}, task_id
    assert not _events(python_run.log("py_read", "Post Execute"), _RUNTIME_STARTED)


def test_the_python_dag_exchanges_data_through_s3(python_run):
    key = f"py/{python_run.run_id}.txt"

    assert _read_object(key) == "from a python dag"
    assert python_run.xcom("py_list") == [key]
    assert python_run.xcom("py_read") == "from a python dag"


def test_a_task_without_the_queue_fails_and_says_to_set_it(unrouted_run):
    assert unrouted_run.state == "failed"
    assert unrouted_run.tis["unrouted_list"]["state"] == "failed"

    records = unrouted_run.log("unrouted_list", "Task failed with exception")
    (failure,) = _events(records, "Task failed with exception")
    assert any(_UNROUTED_MESSAGE in detail["exc_value"] for detail in failure["error_detail"])
    assert not _events(records, _RUNTIME_STARTED)
