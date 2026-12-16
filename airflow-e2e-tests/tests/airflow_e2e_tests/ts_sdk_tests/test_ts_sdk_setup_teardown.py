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
End-to-end tests of setup and teardown tasks in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_setup_teardown.py -xvs

``ts-sdk/example/src/features/setup-teardown.ts`` declares Dags around one cluster: ``create_cluster`` is a
setup, ``delete_cluster`` a teardown that runs after ``run_query``, and ``report`` reads the query's result.
Each ``ts_setup_teardown_*`` variant breaks one part of it, or holds the tasks in a task group.
``ts_setup_teardown_stub`` is a Python Dag whose ``@setup`` and ``@teardown`` stub tasks run TypeScript
handlers.

The teardown writes a ``<dag_id>_deleted`` Variable with its run id, and every handler logs a
``[setup-teardown]`` line. The tests read both, with the task states, to check what ran and in which order.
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
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120

_OK_DAG_ID = "ts_setup_teardown_ok"
_QUERY_FAILS_DAG_ID = "ts_setup_teardown_query_fails"
_SETUP_FAILS_DAG_ID = "ts_setup_teardown_setup_fails"
_TEARDOWN_IGNORED_DAG_ID = "ts_setup_teardown_teardown_ignored"
_TEARDOWN_FAILS_RUN_DAG_ID = "ts_setup_teardown_teardown_fails_run"
_GROUP_DAG_ID = "ts_setup_teardown_group"
_GROUP_TEARDOWN_FAILS_DAG_ID = "ts_setup_teardown_group_teardown_fails"
_TWO_TEARDOWNS_DAG_ID = "ts_setup_teardown_two_teardowns"
_STUB_DAG_ID = "ts_setup_teardown_stub"

_DAG_IDS = [
    _OK_DAG_ID,
    _QUERY_FAILS_DAG_ID,
    _SETUP_FAILS_DAG_ID,
    _TEARDOWN_IGNORED_DAG_ID,
    _TEARDOWN_FAILS_RUN_DAG_ID,
    _GROUP_DAG_ID,
    _GROUP_TEARDOWN_FAILS_DAG_ID,
    _TWO_TEARDOWNS_DAG_ID,
    _STUB_DAG_ID,
]


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: dict[str, dict]

    @property
    def states(self) -> dict[str, str]:
        return {task_id: ti["state"] for task_id, ti in self.tis.items()}

    def xcom(self, task_id: str):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value"
        )["value"]

    def log(self, task_id: str, until: str) -> str:
        """The log of the first try, once it shows ``until``."""
        deadline = time.monotonic() + _LOG_FETCH_TIMEOUT
        while True:
            resp = self.client.get_task_logs(dag_id=self.dag_id, run_id=self.run_id, task_id=task_id)
            text = "\n".join(str(entry) for entry in resp.get("content", []) if isinstance(entry, dict))
            if until in text or time.monotonic() > deadline:
                return text
            time.sleep(3)

    def start(self, task_id: str) -> datetime:
        return datetime.fromisoformat(self.tis[task_id]["start_date"])

    def end(self, task_id: str) -> datetime:
        return datetime.fromisoformat(self.tis[task_id]["end_date"])


def _trigger(client: AirflowClient, dag_id: str) -> str:
    client.un_pause_dag(dag_id)
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]


def _finish(client: AirflowClient, dag_id: str, run_id: str) -> _Run:
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_TS_TASK_TIMEOUT)
    listing = client.get_task_instances(dag_id=dag_id, run_id=run_id)
    assert len(listing["task_instances"]) == listing["total_entries"], "the listing is paged"
    tis = {ti["task_id"]: ti for ti in listing["task_instances"]}
    return _Run(client=client, dag_id=dag_id, run_id=run_id, state=state, tis=tis)


def _deleted_by(client: AirflowClient, dag_id: str) -> str | None:
    """The run id the teardown of a Dag recorded, or ``None`` when it never ran."""
    try:
        return client.get_variable(f"{dag_id}_deleted")["value"]
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == HTTPStatus.NOT_FOUND:
            return None
        raise


def _downstream(client: AirflowClient, dag_id: str) -> dict[str, set[str]]:
    return {task["task_id"]: set(task["downstream_task_ids"]) for task in client.get_tasks(dag_id)["tasks"]}


def _roles(nodes: list[dict]) -> dict[str, str | None]:
    """The setup or teardown role of every task in the nodes of a structure, groups included."""
    roles: dict[str, str | None] = {}
    for node in nodes:
        if node.get("children"):
            roles.update(_roles(node["children"]))
        else:
            roles[node["id"]] = node["setup_teardown_type"]
    return roles


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    client = AirflowClient()
    for dag_id in _DAG_IDS:
        client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    return client


@pytest.fixture(scope="module")
def runs(client: AirflowClient) -> dict[str, _Run]:
    """One finished run of every Dag; the runs go in parallel."""
    run_ids = {dag_id: _trigger(client, dag_id) for dag_id in _DAG_IDS}
    return {dag_id: _finish(client, dag_id, run_id) for dag_id, run_id in run_ids.items()}


# What Airflow reads from the serialized Dag.


@pytest.mark.parametrize("dag_id", [_OK_DAG_ID, _STUB_DAG_ID])
def test_the_ui_marks_the_setup_and_the_teardown(client, dag_id):
    structure = client.get_dag_structure(dag_id)

    roles = _roles(structure["nodes"])
    assert {task_id: role for task_id, role in roles.items() if role} == {
        "create_cluster": "setup",
        "delete_cluster": "teardown",
    }
    paired = [(e["source_id"], e["target_id"]) for e in structure["edges"] if e["is_setup_teardown"]]
    assert paired == [("create_cluster", "delete_cluster")]


@pytest.mark.parametrize("dag_id", [_OK_DAG_ID, _STUB_DAG_ID])
def test_a_teardown_runs_once_its_setup_succeeded(client, dag_id):
    rules = {task["task_id"]: task["trigger_rule"] for task in client.get_tasks(dag_id)["tasks"]}

    assert rules.pop("delete_cluster") == "all_done_setup_success"
    assert set(rules.values()) == {"all_success"}


def test_a_teardown_follows_the_setup_and_the_task_it_cleans_up_after(client):
    assert _downstream(client, _OK_DAG_ID) == {
        "create_cluster": {"run_query", "delete_cluster"},
        "run_query": {"report", "delete_cluster"},
        "report": set(),
        "delete_cluster": set(),
    }


def test_the_tasks_after_a_group_skip_its_teardown(client):
    downstream = _downstream(client, _GROUP_DAG_ID)

    assert downstream["job.run_query"] == {"job.delete_cluster", "report"}
    assert downstream["job.delete_cluster"] == set()
    assert {task for task, after in downstream.items() if "report" in after} == {"job.run_query"}


def test_a_group_with_two_teardowns_ends_at_its_work_tasks(client):
    downstream = _downstream(client, _TWO_TEARDOWNS_DAG_ID)

    assert downstream["job.extract"] == {"job.delete_a", "report"}
    assert downstream["job.load"] == {"job.delete_b", "report"}
    assert downstream["job.delete_a"] == {"job.delete_b"}
    assert downstream["job.delete_b"] == set()


# What runs, and what the Dag run ends as.


def _cluster(create: str, query: str, report: str, delete: str) -> dict[str, str]:
    return {"create_cluster": create, "run_query": query, "report": report, "delete_cluster": delete}


@pytest.mark.parametrize(
    ("dag_id", "run_state", "states"),
    [
        pytest.param(
            _OK_DAG_ID,
            "success",
            _cluster("success", "success", "success", "success"),
            id="every task succeeds",
        ),
        pytest.param(
            _QUERY_FAILS_DAG_ID,
            "failed",
            _cluster("success", "failed", "upstream_failed", "success"),
            id="the teardown runs after a failed query",
        ),
        pytest.param(
            _SETUP_FAILS_DAG_ID,
            "failed",
            _cluster("failed", "upstream_failed", "upstream_failed", "upstream_failed"),
            id="the teardown does not run after a failed setup",
        ),
        pytest.param(
            _TEARDOWN_IGNORED_DAG_ID,
            "success",
            _cluster("success", "success", "success", "failed"),
            id="a failed teardown does not fail the run",
        ),
        pytest.param(
            _TEARDOWN_FAILS_RUN_DAG_ID,
            "failed",
            _cluster("success", "success", "success", "failed"),
            id="a failed teardown fails the run with onFailureFailDagrun",
        ),
        pytest.param(
            _GROUP_DAG_ID,
            "success",
            {
                "job.create_cluster": "success",
                "job.run_query": "success",
                "job.delete_cluster": "success",
                "report": "success",
            },
            id="a group of setup, work and teardown",
        ),
        pytest.param(
            _GROUP_TEARDOWN_FAILS_DAG_ID,
            "success",
            {
                "job.create_cluster": "success",
                "job.run_query": "success",
                "job.delete_cluster": "failed",
                "report": "success",
            },
            id="a failed teardown in a group does not stop the task after it",
        ),
        pytest.param(
            _TWO_TEARDOWNS_DAG_ID,
            "success",
            {
                "job.create": "success",
                "job.extract": "success",
                "job.load": "success",
                "job.delete_a": "success",
                "job.delete_b": "success",
                "report": "success",
            },
            id="a group with two teardowns",
        ),
        pytest.param(
            _STUB_DAG_ID,
            "success",
            {"create_cluster": "success", "run_query": "success", "delete_cluster": "success"},
            id="a Python Dag with stub tasks",
        ),
    ],
)
def test_the_task_states_and_the_run_state(runs, dag_id, run_state, states):
    run = runs[dag_id]

    assert run.states == states
    assert run.state == run_state


# What the handlers did.


def test_the_setup_result_reaches_the_tasks_after_it(runs):
    run = runs[_OK_DAG_ID]

    assert run.xcom("create_cluster") == "cluster-1"
    assert run.xcom("run_query") == 42
    assert run.xcom("report") == 42


def test_the_handlers_of_a_group_pass_the_setup_result(runs):
    assert runs[_GROUP_DAG_ID].xcom("job.run_query") == "ran on cluster-1"


def test_the_stub_handlers_pass_the_setup_result(runs):
    run = runs[_STUB_DAG_ID]

    assert run.xcom("create_cluster") == "cluster-1"
    assert run.xcom("run_query") == 42


@pytest.mark.parametrize("dag_id", [_OK_DAG_ID, _STUB_DAG_ID])
def test_the_logs_show_each_step(runs, dag_id):
    run = runs[dag_id]

    assert "[setup-teardown] create_cluster" in run.log("create_cluster", until="[setup-teardown]")
    assert "[setup-teardown] run_query on cluster-1" in run.log("run_query", until="[setup-teardown]")
    assert "[setup-teardown] delete_cluster cluster-1" in run.log("delete_cluster", until="[setup-teardown]")


@pytest.mark.parametrize("dag_id", [_OK_DAG_ID, _QUERY_FAILS_DAG_ID, _TEARDOWN_IGNORED_DAG_ID, _STUB_DAG_ID])
def test_the_teardown_starts_after_the_setup_and_the_work_ended(runs, dag_id):
    run = runs[dag_id]

    assert run.start("run_query") >= run.end("create_cluster")
    assert run.start("delete_cluster") >= run.end("run_query")


def test_the_teardown_records_its_run(client, runs):
    for dag_id in (_OK_DAG_ID, _QUERY_FAILS_DAG_ID, _STUB_DAG_ID):
        assert _deleted_by(client, dag_id) == runs[dag_id].run_id, dag_id


def test_the_teardown_cleans_up_after_a_failed_query(runs):
    run = runs[_QUERY_FAILS_DAG_ID]

    assert "query failed" in run.log("run_query", until="query failed")
    assert "[setup-teardown] delete_cluster cluster-1" in run.log("delete_cluster", until="[setup-teardown]")


def test_a_failed_setup_leaves_no_teardown_to_run(client, runs):
    run = runs[_SETUP_FAILS_DAG_ID]

    assert "cluster did not start" in run.log("create_cluster", until="cluster did not start")
    assert run.tis["delete_cluster"]["try_number"] == 0
    assert _deleted_by(client, _SETUP_FAILS_DAG_ID) is None


# Clearing.


def test_clearing_a_task_clears_its_setup_and_its_teardown_too(client):
    run_id = _trigger(client, _OK_DAG_ID)
    first = _finish(client, _OK_DAG_ID, run_id)
    assert first.state == "success", first.states

    client.clear_task_instances(_OK_DAG_ID, run_id, task_ids=["run_query"])
    second = _finish(client, _OK_DAG_ID, run_id)

    assert second.state == "success", second.states
    tries = {task_id: ti["try_number"] for task_id, ti in second.tis.items()}
    # `report` comes after the cleared task but is not part of its setup and teardown, so it stays.
    assert tries == {"create_cluster": 2, "run_query": 2, "delete_cluster": 2, "report": 1}
