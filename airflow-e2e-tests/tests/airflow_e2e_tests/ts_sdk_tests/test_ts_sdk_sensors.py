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
End-to-end tests of sensors in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_sensors.py -xvs

``ts-sdk/example/src/features/sensors-deferral.ts`` declares ``ts_sensors``. Its ``arm_flag`` task sets a Variable
after 25 seconds, and most sensors wait for it in a different mode or with a different setting. Four more never
see the flag and end by their timeout or failure setting. ``ts_sensors_stub`` is a Python Dag whose stub task is a
``TaskHandler.sensor``, and the sensor of ``ts_sensors_default_timeout`` sets no timeout.

The tests read the states each task instance showed while the run went on, the XComs, and the task logs, where
the runtime records every reschedule, poke and timeout.
"""

from __future__ import annotations

import re
import time
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_TS_TASK_TIMEOUT = 600
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120
_POLL_INTERVAL = 1

_DAG_ID = "ts_sensors"
_STUB_DAG_ID = "ts_sensors_stub"
_DEFAULT_TIMEOUT_DAG_ID = "ts_sensors_default_timeout"
_DAG_IDS = [_DAG_ID, _STUB_DAG_ID, _DEFAULT_TIMEOUT_DAG_ID]

# The Variable the stub sensor waits for to be "yes"; the test sets it once the sensor has rescheduled.
_STUB_VARIABLE = "ts_sensors_stub_ready"

# ``[sensors] default_timeout`` of the stack, set in ``conftest.py``.
_STACK_DEFAULT_TIMEOUT = 300

_RESCHEDULING = "Sensor not done, rescheduling"
_POKING_AGAIN = "Sensor not done, poking again"
_BACKOFF_INTERVAL = re.compile(r"new reschedule interval is (\d+(?:\.\d+)?)")
_TIMED_OUT = re.compile(
    r"Sensor has timed out; run duration of (\d+(?:\.\d+)?) seconds exceeds the specified timeout of (\d+)"
)


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: list[dict]
    # Every state each task instance showed while the run went on, as the polling saw it.
    seen: dict[str, set[str]] = field(default_factory=dict)

    def ti(self, task_id: str, map_index: int = -1) -> dict:
        (found,) = [ti for ti in self.tis if ti["task_id"] == task_id and ti["map_index"] == map_index]
        return found

    @property
    def states(self) -> dict[str, str]:
        return {ti["task_id"]: ti["state"] for ti in self.tis if ti["map_index"] == -1}

    def xcom(self, task_id: str, map_index: int = -1):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value", map_index=map_index
        )["value"]

    def log(self, task_id: str, until: str) -> list[dict]:
        """The records of the first try, once one of them shows ``until``."""
        deadline = time.monotonic() + _LOG_FETCH_TIMEOUT
        while True:
            resp = self.client.get_task_logs(dag_id=self.dag_id, run_id=self.run_id, task_id=task_id)
            records = [entry for entry in resp.get("content", []) if isinstance(entry, dict)]
            if (
                any(until in str(record.get("event", "")) for record in records)
                or time.monotonic() > deadline
            ):
                return records
            time.sleep(3)


def _events(records: list[dict], text: str) -> list[dict]:
    return [record for record in records if text in str(record.get("event", ""))]


def _moment(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _trigger(client: AirflowClient, dag_id: str) -> str:
    client.un_pause_dag(dag_id)
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]


def _follow(
    client: AirflowClient,
    run_ids: dict[str, str],
    on_poll: Callable[[str, dict[str, set[str]]], None] | None = None,
) -> dict[str, _Run]:
    """
    Poll the runs until each one ends, and note every state each task instance shows on the way.

    ``on_poll`` gets the Dag id and the states seen so far after every poll of a run that is still going.
    """
    pending = dict(run_ids)
    seen: dict[str, dict[str, set[str]]] = {dag_id: defaultdict(set) for dag_id in run_ids}
    finished: dict[str, _Run] = {}
    deadline = time.monotonic() + _TS_TASK_TIMEOUT
    while pending:
        for dag_id, run_id in list(pending.items()):
            # The state first, so the task instances read next are the final ones when the run has ended.
            state = client.get_dag_run(dag_id=dag_id, run_id=run_id)["state"]
            listing = client.get_task_instances(dag_id=dag_id, run_id=run_id)
            assert len(listing["task_instances"]) == listing["total_entries"], "the listing is paged"
            for ti in listing["task_instances"]:
                seen[dag_id][ti["task_id"]].add(ti["state"])
            if state in {"success", "failed"}:
                finished[dag_id] = _Run(
                    client=client,
                    dag_id=dag_id,
                    run_id=run_id,
                    state=state,
                    tis=listing["task_instances"],
                    seen=dict(seen[dag_id]),
                )
                del pending[dag_id]
            elif on_poll is not None:
                on_poll(dag_id, seen[dag_id])
        if pending:
            if time.monotonic() > deadline:
                raise TimeoutError(f"Runs {pending} did not end within {_TS_TASK_TIMEOUT} seconds.")
            time.sleep(_POLL_INTERVAL)
    return finished


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    client = AirflowClient()
    for dag_id in _DAG_IDS:
        client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    return client


@pytest.fixture(scope="module")
def run_ids(client: AirflowClient) -> dict[str, str]:
    """One run of each Dag, all started together so their waits overlap."""
    client.set_variable(_STUB_VARIABLE, "no")
    return {dag_id: _trigger(client, dag_id) for dag_id in _DAG_IDS}


@pytest.fixture(scope="module")
def runs(client: AirflowClient, run_ids: dict[str, str]) -> dict[str, _Run]:
    """The finished runs of ``ts_sensors`` and the stub Dag; the stub sensor is released once it has waited."""
    released = False

    def release(dag_id: str, seen: dict[str, set[str]]) -> None:
        nonlocal released
        if dag_id == _STUB_DAG_ID and not released and "up_for_reschedule" in seen["wait_for_report"]:
            client.set_variable(_STUB_VARIABLE, "yes")
            released = True

    return _follow(client, {dag_id: run_ids[dag_id] for dag_id in (_DAG_ID, _STUB_DAG_ID)}, release)


@pytest.fixture(scope="module")
def run(runs: dict[str, _Run]) -> _Run:
    return runs[_DAG_ID]


@pytest.fixture(scope="module")
def stub_run(runs: dict[str, _Run]) -> _Run:
    return runs[_STUB_DAG_ID]


@pytest.fixture(scope="module")
def default_timeout_run(client: AirflowClient, run_ids: dict[str, str], runs) -> _Run:
    """The run whose sensor has no timeout; it ends at the stack's default, so it is awaited last."""
    dag_id = _DEFAULT_TIMEOUT_DAG_ID
    return _follow(client, {dag_id: run_ids[dag_id]})[dag_id]


# Dag definition: states and results.


def test_every_sensor_ends_the_way_its_settings_say(run):
    assert run.states == {
        "arm_flag": "success",
        "wait_reschedule": "success",
        "wait_poke": "success",
        "wait_backoff": "success",
        "wait_class": "success",
        "instances": "success",
        "checks.wait_in_group": "success",
        "flaky_silent": "success",
        "times_out": "failed",
        "times_out_soft": "skipped",
        "broken_never_fail": "skipped",
        "summarize": "success",
    }


def test_the_summary_runs_after_a_sensor_failed(run):
    assert run.state == "success", run.states
    assert run.xcom("summarize") == "all sensors ended"


def test_a_reschedule_is_not_a_new_try(run):
    # times_out asks for two retries, and a timeout is not retried.
    assert {ti["try_number"] for ti in run.tis} == {1}


# Reschedule mode.


def test_a_sensor_in_reschedule_mode_waits_in_up_for_reschedule(run):
    assert "up_for_reschedule" in run.seen["wait_reschedule"]
    assert "up_for_retry" not in run.seen["wait_reschedule"]


def test_the_sensor_reads_how_often_it_rescheduled(run):
    reschedules = run.xcom("wait_reschedule")["reschedules"]
    records = run.log("wait_reschedule", until="Success criteria met")

    # arm_flag takes 25 seconds, and the sensor wakes every 5.
    assert reschedules >= 2
    assert len(_events(records, _RESCHEDULING)) == reschedules


def test_a_reschedule_waits_for_the_poke_interval(run):
    records = _events(run.log("wait_reschedule", until="Success criteria met"), _RESCHEDULING)

    gaps = [_moment(r["reschedule_date"]) - _moment(r["timestamp"]) for r in records]
    assert gaps
    assert all(abs(gap.total_seconds() - 5) < 1 for gap in gaps), gaps


def test_exponential_backoff_grows_the_interval_up_to_the_max_wait(run):
    records = run.log("wait_backoff", until="Success criteria met")

    intervals = [float(m.group(1)) for r in records if (m := _BACKOFF_INTERVAL.search(str(r["event"])))]
    assert intervals[0] == 1
    assert max(intervals) > intervals[0]
    assert max(intervals) <= 8
    assert len(_events(records, _RESCHEDULING)) == run.xcom("wait_backoff")["reschedules"]


def test_a_timeout_counts_from_the_first_run_and_fails_without_a_retry(run):
    records = run.log("times_out", until="Sensor timed out")

    (timed_out,) = _events(records, "Sensor timed out")
    match = _TIMED_OUT.search(timed_out["error"])
    assert match, timed_out
    # Each run lasts a moment, so only a count from the first run reaches the timeout of 8 seconds.
    assert 8 < float(match.group(1)) < 60
    assert run.ti("times_out")["try_number"] == 1
    assert "up_for_retry" not in run.seen["times_out"]


def test_soft_fail_skips_a_sensor_that_timed_out(run):
    records = run.log("times_out_soft", until="Skipping this task instance")

    (skipped,) = _events(records, "Skipping this task instance")
    assert "Sensor has timed out" in skipped["reason"]
    assert "failed" not in run.seen["times_out_soft"]


# Poke mode.


def test_a_sensor_in_poke_mode_keeps_its_slot_between_pokes(run):
    records = run.log("wait_poke", until="Success criteria met")

    assert run.xcom("wait_poke") == "poke-ready"
    assert "up_for_reschedule" not in run.seen["wait_poke"]
    # arm_flag takes 25 seconds, and the sensor pokes every 2.
    assert len(_events(records, _POKING_AGAIN)) >= 5
    assert not _events(records, _RESCHEDULING)


def test_silent_fail_keeps_poking_after_a_poke_failed(run):
    records = run.log("flaky_silent", until="Success criteria met")

    assert run.xcom("flaky_silent") == {"calls": 4}
    assert len(_events(records, "Sensor poke failed")) == 3
    assert {r["level"] for r in _events(records, "Sensor poke failed")} == {"error"}


def test_never_fail_skips_a_sensor_whose_poke_raises(run):
    records = run.log("broken_never_fail", until="Skipping this task instance")

    (skipped,) = _events(records, "Skipping this task instance")
    assert "neverFail" in skipped["reason"]


# Other ways to declare a sensor.


def test_a_sensor_class_takes_the_task_options_over_its_own_settings(client, run):
    operators = {task["task_id"]: task["operator_name"] for task in client.get_tasks(_DAG_ID)["tasks"]}
    records = _events(run.log("wait_class", until="Success criteria met"), _RESCHEDULING)

    assert operators["wait_class"] == "VariableSensor"
    assert run.xcom("wait_class") == "class-ready"
    # The class asks for 10 seconds, and the task option for 5.
    gaps = [(_moment(r["reschedule_date"]) - _moment(r["timestamp"])).total_seconds() for r in records]
    assert gaps
    assert all(abs(gap - 5) < 1 for gap in gaps), gaps


def test_a_mapped_sensor_runs_one_instance_per_element(run):
    assert {ti["state"] for ti in run.tis if ti["task_id"] == "wait_mapped"} == {"success"}
    assert [run.xcom("wait_mapped", map_index=index) for index in (0, 1)] == [1, 2]


def test_a_sensor_in_a_task_group_keeps_its_settings(run):
    assert run.xcom("checks.wait_in_group") == "group-ready"
    assert "up_for_reschedule" in run.seen["checks.wait_in_group"]


# Python Dag with stub TaskHandler.


def test_a_stub_task_reschedules_until_its_handler_is_done(stub_run):
    assert stub_run.state == "success", stub_run.states
    assert "up_for_reschedule" in stub_run.seen["wait_for_report"]
    assert stub_run.ti("wait_for_report")["try_number"] == 1
    assert stub_run.states == {"wait_for_report": "success", "publish_report": "success"}
    assert stub_run.xcom("publish_report") == "published"


# The default timeout.


def test_a_sensor_without_a_timeout_ends_at_the_default_timeout(default_timeout_run):
    records = default_timeout_run.log("never_ready", until="Sensor timed out")

    assert default_timeout_run.state == "failed"
    assert default_timeout_run.states == {"never_ready": "failed"}
    assert default_timeout_run.ti("never_ready")["try_number"] == 1
    (timed_out,) = _events(records, "Sensor timed out")
    match = _TIMED_OUT.search(timed_out["error"])
    assert match, timed_out
    assert int(match.group(2)) == _STACK_DEFAULT_TIMEOUT
