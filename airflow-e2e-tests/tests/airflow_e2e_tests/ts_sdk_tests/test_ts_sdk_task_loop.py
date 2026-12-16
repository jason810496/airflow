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
End-to-end tests of task loops in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_task_loop.py -xvs

``ts-sdk/example/src/features/task-loop.ts`` declares two Dags. ``ts_task_loop`` refines the square root of two
with Newton's method until its gate says the error is small, then runs a fixed-count loop.
``ts_task_loop_capped`` has a gate that never says stop and may retry, so its loop fails at ``maxIterations``.
``ts_task_loop_stub`` is a Python Dag with the same body as stub tasks and a gate written in Python.
In each, ``report`` sits outside the loop and reads every iteration of a body task.

The tests read each iteration of a loop task by the ``region_id`` and ``region_index`` of its task instance.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_TS_TASK_TIMEOUT = 600
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120

_DAG_ID = "ts_task_loop"
_CAPPED_DAG_ID = "ts_task_loop_capped"
_STUB_DAG_ID = "ts_task_loop_stub"

_DECISION_REASON_KEY = "_airflow_loop_decision_reason"

# Newton's method from 1.0 reaches an error below 1e-6 at its fourth estimate.
_NEWTON_ESTIMATES = [1.5, 1.4166666666666665, 1.4142156862745097, 1.4142135623746899]
_REFINE_ITERATIONS = list(range(1, len(_NEWTON_ESTIMATES) + 1))


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: list[dict]

    @property
    def ti_states(self) -> dict[str, list[str]]:
        """Every task's instance states, in iteration order."""
        return {ti["task_id"]: [other["state"] for other in self.instances(ti["task_id"])] for ti in self.tis}

    def instances(self, task_id: str) -> list[dict]:
        """The task instances of a task, iteration by iteration."""
        return sorted((ti for ti in self.tis if ti["task_id"] == task_id), key=_iteration)

    def iterations(self, task_id: str) -> list[int]:
        return [_iteration(ti) for ti in self.instances(task_id)]

    def states(self, task_id: str) -> list[str]:
        return [ti["state"] for ti in self.instances(task_id)]

    def _instance(self, task_id: str, iteration: int) -> dict:
        (found,) = (ti for ti in self.instances(task_id) if _iteration(ti) == iteration)
        return found

    def xcom(self, task_id: str, iteration: int | None = None, key: str = "return_value"):
        """An XCom of a task outside a loop, or of one iteration of a loop task."""
        region = self._region(task_id, iteration)
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key=key, **region
        )["value"]

    def values(self, task_id: str) -> list:
        """The return value of every iteration of a loop task."""
        return [self.xcom(task_id, iteration) for iteration in self.iterations(task_id)]

    def reason(self, gate_id: str, iteration: int) -> str:
        """The reason the gate gave for its decision in an iteration."""
        return self.xcom(gate_id, iteration, key=_DECISION_REASON_KEY)

    def log(self, task_id: str, iteration: int, until: str, try_number: int = 1) -> str:
        """The log of an iteration's try, once it shows ``until``."""
        region = self._region(task_id, iteration)
        deadline = time.monotonic() + _LOG_FETCH_TIMEOUT
        while True:
            resp = self.client.get_task_logs(
                dag_id=self.dag_id, run_id=self.run_id, task_id=task_id, try_number=try_number, **region
            )
            text = "\n".join(str(entry) for entry in resp.get("content", []) if isinstance(entry, dict))
            if until in text or time.monotonic() > deadline:
                return text
            time.sleep(3)

    def _region(self, task_id: str, iteration: int | None) -> dict:
        if iteration is None:
            return {}
        ti = self._instance(task_id, iteration)
        return {"region_id": ti["region_id"], "region_index": ti["region_index"]}


def _iteration(ti: dict) -> int:
    return ti["loop_iteration"]["iteration"] if ti.get("loop_iteration") else 0


def _trigger_and_wait(client: AirflowClient, dag_id: str) -> _Run:
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_TS_TASK_TIMEOUT)
    listing = client.get_task_instances(dag_id=dag_id, run_id=run_id)
    tis = listing.get("task_instances", [])
    assert len(tis) == listing["total_entries"], "the listing is paged; read every page"
    return _Run(client=client, dag_id=dag_id, run_id=run_id, state=state, tis=tis)


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    client = AirflowClient()
    for dag_id in (_DAG_ID, _CAPPED_DAG_ID, _STUB_DAG_ID):
        client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    return client


@pytest.fixture(scope="module")
def run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _DAG_ID)


@pytest.fixture(scope="module")
def capped_run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _CAPPED_DAG_ID)


@pytest.fixture(scope="module")
def stub_run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _STUB_DAG_ID)


# A Dag definition: a loop that its gate stops, and a fixed-count loop.


def test_the_run_succeeds(run):
    assert run.state == "success", run.ti_states
    assert {ti["state"] for ti in run.tis} == {"success"}


def test_the_gate_stops_the_loop_before_its_cap(run):
    # The cap is ten; the gate's handler stops the loop once the error is small enough.
    for task_id in ("refine.improve", "refine.evaluate", "refine.accurateEnough"):
        assert run.iterations(task_id) == _REFINE_ITERATIONS, task_id


def test_a_fixed_count_loop_runs_its_bound(run):
    assert run.iterations("poll.tick") == [1, 2, 3]
    assert run.iterations("poll.__loop_gate") == [1, 2, 3]


def test_each_iteration_reads_the_previous_one(run):
    assert run.values("refine.improve") == pytest.approx(_NEWTON_ESTIMATES)
    # `tick` adds one to what the previous iteration returned.
    assert run.values("poll.tick") == [1, 2, 3]


def test_a_handler_knows_its_iteration_and_the_cap(run):
    message = "iteration 2 of 10"

    assert message in run.log("refine.improve", 2, until=message)


def test_the_gate_gives_its_reason_for_each_decision(run):
    assert run.reason("refine.accurateEnough", 1) == "error 2.5e-1"
    assert run.reason("refine.accurateEnough", 4) == "error 4.5e-12"


def test_a_task_outside_the_loop_reads_every_iteration(run):
    report = run.xcom("report")

    assert report["iterations"] == len(_REFINE_ITERATIONS)
    assert report["estimate"] == pytest.approx(2**0.5)
    # Each iteration improves on the previous one.
    assert report["errors"] == sorted(report["errors"], reverse=True)
    assert len(set(report["errors"])) == len(report["errors"])
    assert report["errors"][-1] < 1e-6


# A Dag definition: a gate that never says stop.


def test_a_loop_that_hits_its_cap_fails_the_run(capped_run):
    assert capped_run.state == "failed", capped_run.ti_states
    assert capped_run.iterations("stuck.count") == [1, 2]
    assert capped_run.iterations("stuck.neverEnough") == [1, 2]


def test_the_gate_at_the_cap_fails_without_a_retry(capped_run):
    gates = capped_run.instances("stuck.neverEnough")

    assert [ti["state"] for ti in gates] == ["success", "failed"]
    # The gate may retry twice, but the cap is not an error a retry could fix.
    assert [ti["max_tries"] for ti in gates] == [2, 2]
    assert [ti["try_number"] for ti in gates] == [1, 1]


def test_the_failed_gate_says_why(capped_run):
    reason = "value 2 is never enough"
    message = f"Loop condition remained false at max_iterations=2: {reason}"

    assert capped_run.reason("stuck.neverEnough", 2) == reason
    assert message in capped_run.log("stuck.neverEnough", 2, until=message)


# A Python Dag whose stub tasks run TypeScript handlers in a loop with a Python gate.


def test_the_stub_run_succeeds(stub_run):
    assert stub_run.state == "success", stub_run.ti_states
    assert {ti["state"] for ti in stub_run.tis} == {"success"}


def test_the_python_gate_stops_a_loop_of_stub_tasks(stub_run):
    for task_id in ("refine.improve", "refine.evaluate", "refine.accurate_enough"):
        assert stub_run.iterations(task_id) == _REFINE_ITERATIONS, task_id
    assert stub_run.reason("refine.accurate_enough", 1) == "error 0.25"
    assert stub_run.reason("refine.accurate_enough", 4) == "error 4.5e-12"


def test_a_stub_handler_reads_the_previous_iteration(stub_run):
    message = "iteration 2 of 10"

    assert stub_run.values("refine.improve") == pytest.approx(_NEWTON_ESTIMATES)
    assert message in stub_run.log("refine.improve", 2, until=message)


def test_a_stub_handler_outside_the_loop_reads_every_iteration(stub_run):
    report = stub_run.xcom("report")

    assert report["iterations"] == len(_REFINE_ITERATIONS)
    assert report["estimate"] == pytest.approx(2**0.5)
    assert report["errors"] == sorted(report["errors"], reverse=True)
    assert report["errors"][-1] < 1e-6
