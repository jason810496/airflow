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
End-to-end tests of assets, schedules and timetables in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_assets.py -xvs

``ts-sdk/example/src/features/assets.ts`` declares the Dags. ``ts_assets_producer`` emits asset events and the
``ts_assets_*`` consumers run on them. The ``ts_sched_*``, ``ts_timetable_*`` and ``ts_partition_*`` Dags show
each schedule, ``ts_workday`` uses the timetable of a plugin, and ``ts_watch_consumer`` runs when a watcher's trigger
fires. ``ts_assets_stub``, ``ts_assets_stub_flow`` and ``ts_assets_stub_triggered`` are Python Dags whose stub
tasks use their assets from TypeScript handlers.

Airflow creates the consumer runs, so the tests find them through the events that caused them. The assets are
shared by every Dag, so a test reads only the events of the run it started, or checks a relation that holds
whatever else the stack holds.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from http import HTTPStatus
from random import SystemRandom
from typing import TypeVar
from zoneinfo import ZoneInfo

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

T = TypeVar("T")

_TS_TASK_TIMEOUT = 600
# Airflow creates a run a few seconds after the event that causes it.
_RUN_CREATION_TIMEOUT = 180
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120
_IMPORT_ERROR_TIMEOUT = 180

_PRODUCER = "ts_assets_producer"
_UNDECLARED_OUTLET = "ts_assets_undeclared"
_UNDECLARED_INLET = "ts_assets_inlet_undeclared"
_UNDECLARED_STATE = "ts_assets_state_undeclared"
_MISSING_REF = "ts_assets_missing_ref"
_DUPLICATES = ("ts_assets_dup_a", "ts_assets_dup_b")
_MAPPED = "ts_assets_mapped"
_STATE = "ts_assets_state"
_ALIAS_READER = "ts_assets_alias_inlet"
_FILTERS = "ts_assets_filters"
_STUB = "ts_assets_stub"
_STUB_FLOW = "ts_assets_stub_flow"
_STUB_TRIGGERED = "ts_assets_stub_triggered"
_WORKDAY = "ts_workday"
_WATCH_CONSUMER = "ts_watch_consumer"
_INVALID_DAG = "ts_assets_invalid"
_INVALID_BUNDLE_FILE = "assets-invalid.min.mjs"

# The Dags that ``ts_assets_producer`` runs, through the events of ``ts_orders`` and ``ts_guarded``.
_CONSUMERS = (
    "ts_assets_consumer",
    "ts_assets_ref",
    "ts_assets_batched",
    "ts_assets_all",
    "ts_assets_any",
    "ts_assets_guarded",
    "ts_timetable_asset_or_time",
)
# Each of these starts a run for the events that ``partitions`` sends. ``ts_partition_rollup_all`` waits for
# every hour of a day, so the same events start none.
_PARTITION_DAGS = (
    "ts_partition_identity",
    "ts_partition_consumer",
    "ts_partition_pairs",
    "ts_partition_product",
    "ts_partition_rollup",
    "ts_partition_fanout",
    "ts_partition_plugin",
)
_WAITING_PARTITION_DAG = "ts_partition_rollup_all"
_UNDECLARED_CASES = [
    (_UNDECLARED_OUTLET, "emit", 'The asset "ts_guarded" is not an outlet of this task'),
    (_UNDECLARED_INLET, "read", 'The asset "ts_guarded" is not an inlet of this task'),
    (
        _UNDECLARED_STATE,
        "undeclared",
        'The asset "ts_guarded" is neither an inlet nor an outlet of this task',
    ),
    (_UNDECLARED_STATE, "alias", "assetStateStore() takes an asset or an asset reference, not an alias"),
    (_MISSING_REF, "plan", 'The reference to the asset named "ts_does_not_exist" points at no asset'),
]

_ORDERS_URI = "file:///tmp/airflow-assets/orders"
_WATCH_FILE = "/tmp/airflow-assets/incoming.csv"


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: dict[str, dict]

    def xcom(self, task_id: str, map_index: int = -1):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value", map_index=map_index
        )["value"]

    def events(self, **filters) -> list[dict]:
        """The asset events that tasks of this run emitted, oldest first."""
        return self.client.list_asset_events(source_run_id=self.run_id, source_dag_id=self.dag_id, **filters)

    def error(self, task_id: str) -> str:
        """The error the runtime logged when the task failed, once the task log is served."""
        deadline = time.monotonic() + _LOG_FETCH_TIMEOUT
        while True:
            logs = self.client.get_task_logs(dag_id=self.dag_id, run_id=self.run_id, task_id=task_id)
            errors = [
                str(r["error"]) for r in logs.get("content", []) if isinstance(r, dict) and "error" in r
            ]
            if errors or time.monotonic() > deadline:
                return errors[0] if errors else ""
            time.sleep(3)


def _wait_until(what: str, look: Callable[[], T | None], timeout: float = _RUN_CREATION_TIMEOUT) -> T:
    """Call *look* until it returns something other than ``None`` or ``False``."""
    deadline = time.monotonic() + timeout
    while True:
        found = look()
        if found:
            return found
        if time.monotonic() > deadline:
            raise TimeoutError(f"Did not see {what} within {timeout}s")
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


def _run_all(client: AirflowClient, dag_ids: list[str]) -> dict[str, _Run]:
    """Run each Dag once, all at the same time."""
    run_ids = {dag_id: _trigger(client, dag_id) for dag_id in dag_ids}
    return {dag_id: _finish(client, dag_id, run_id) for dag_id, run_id in run_ids.items()}


def _asset_id(client: AirflowClient, name: str) -> int:
    return next(asset["id"] for asset in client.list_assets(name_pattern=name) if asset["name"] == name)


def _asset(client: AirflowClient, name: str) -> dict:
    return next(asset for asset in client.list_assets(name_pattern=name) if asset["name"] == name)


def _by_task(events: list[dict]) -> dict[tuple[str, str], dict]:
    """Index the events of one run by (task id, asset name); a test names a run that emits each pair once."""
    indexed = {(event["source_task_id"], event["name"]): event for event in events}
    assert len(indexed) == len(events), [(e["source_task_id"], e["name"]) for e in events]
    return indexed


def _outline(expression: dict) -> object:
    """Reduce an asset expression of a Dag to names, with ``all`` and ``any`` as tuples of their parts."""
    if "asset" in expression:
        return expression["asset"]["name"]
    if "alias" in expression:
        return f"alias:{expression['alias']['name']}"
    if "asset_ref" in expression:
        return f"ref:{expression['asset_ref']['name']}"
    ((operator, parts),) = expression.items()
    return (operator, [_outline(part) for part in parts])


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    return AirflowClient()


@pytest.fixture(scope="module")
def registered(client) -> None:
    """Wait for the Dags, and unpause the ones that run on events: a paused Dag queues no event."""
    for dag_id in (
        _PRODUCER,
        _UNDECLARED_OUTLET,
        _UNDECLARED_INLET,
        _UNDECLARED_STATE,
        _MISSING_REF,
        *_DUPLICATES,
        _MAPPED,
        _STATE,
        _ALIAS_READER,
        _FILTERS,
        _STUB,
        _STUB_FLOW,
        _STUB_TRIGGERED,
        _WORKDAY,
        _WATCH_CONSUMER,
        *_CONSUMERS,
        *_PARTITION_DAGS,
        _WAITING_PARTITION_DAG,
    ):
        client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    for dag_id in (*_CONSUMERS, _STUB_TRIGGERED, _WATCH_CONSUMER, *_PARTITION_DAGS, _WAITING_PARTITION_DAG):
        client.un_pause_dag(dag_id)


@pytest.fixture(scope="module")
def producer_run(client, registered) -> _Run:
    return _finish(client, _PRODUCER, _trigger(client, _PRODUCER))


@pytest.fixture(scope="module")
def consumer_runs(client, producer_run) -> dict[str, _Run]:
    """The run each consumer Dag started for the events of the producer's run, once they ended."""

    def look_for_runs() -> dict[str, str] | None:
        found = {
            created["dag_id"]: created["run_id"]
            for event in producer_run.events()
            for created in event["created_dagruns"]
            if created["dag_id"] in _CONSUMERS
        }
        return found if set(found) == set(_CONSUMERS) else None

    run_ids = _wait_until(f"a run of each of {_CONSUMERS}", look_for_runs)
    return {dag_id: _finish(client, dag_id, run_id) for dag_id, run_id in run_ids.items()}


@pytest.fixture(scope="module")
def runs(client, consumer_runs) -> dict[str, _Run]:
    """One finished run of each Dag that writes events, fails on purpose or reads state, all at once."""
    return _run_all(
        client,
        [
            _UNDECLARED_OUTLET,
            _UNDECLARED_INLET,
            _UNDECLARED_STATE,
            _MISSING_REF,
            *_DUPLICATES,
            _MAPPED,
            _STATE,
            _STUB,
            _STUB_FLOW,
            _WORKDAY,
        ],
    )


@pytest.fixture(scope="module")
def reader_runs(client, runs) -> dict[str, _Run]:
    """The Dags that read what the earlier runs wrote."""
    return _run_all(client, [_ALIAS_READER, _FILTERS])


@pytest.fixture(scope="module")
def triggered_stub_run(client, runs) -> _Run:
    """The run of ``ts_assets_stub_triggered`` that the event of ``ts_assets_stub_flow`` started."""

    def look_for_run() -> str | None:
        for event in runs[_STUB_FLOW].events(name_pattern="ts_stub_orders"):
            for created in event["created_dagruns"]:
                if created["dag_id"] == _STUB_TRIGGERED:
                    return created["run_id"]
        return None

    return _finish(client, _STUB_TRIGGERED, _wait_until("a run of the triggered stub Dag", look_for_run))


def _utc(text: str | None) -> datetime:
    assert text is not None
    return datetime.fromisoformat(text)


@pytest.mark.parametrize(
    ("dag_id", "summary"),
    [
        ("ts_sched_daily", "0 0 * * *"),
        ("ts_sched_quarterly", "0 0 1 */3 *"),
        ("ts_sched_cron", "30 3 * * MON-FRI"),
        ("ts_sched_once", "@once"),
        ("ts_sched_continuous", "@continuous"),
        ("ts_sched_none", None),
        ("ts_timetable_cron_tz", "0 3 * * *"),
        ("ts_timetable_cron_di", "0 3 * * *"),
        ("ts_timetable_multi_cron", "0 3 * * 1-5, 0 9 * * 6"),
        ("ts_timetable_cron_partition", "0 * * * *"),
        ("ts_timetable_delta", "6:00:00"),
        ("ts_timetable_delta_di", "1 day, 0:00:00"),
        ("ts_timetable_delta_minute", "0:01:00"),
        ("ts_timetable_events", "Two dates"),
        ("ts_timetable_once", "@once"),
        ("ts_timetable_continuous", "@continuous"),
        ("ts_timetable_none", None),
        ("ts_timetable_partitioned_at_runtime", "PartitionedAtRuntime"),
        ("ts_timetable_asset_or_time", "Asset or 0 3 * * *"),
        ("ts_timetable_asset_and_time", "Asset and 0 3 * * *"),
        ("ts_assets_consumer", "Asset"),
        ("ts_partition_consumer", "Partitioned Asset"),
    ],
)
def test_a_schedule_reaches_airflow_as_the_timetable_python_builds(client, registered, dag_id, summary):
    assert client.get_dag_details(dag_id)["timetable_summary"] == summary


def test_a_cron_timetable_runs_at_the_local_time_of_its_time_zone(client, registered):
    details = client.get_dag_details("ts_timetable_cron_tz")

    run_after = _utc(details["next_dagrun_run_after"])
    assert run_after.astimezone(ZoneInfo("Europe/Amsterdam")).hour == 3
    assert _utc(details["next_dagrun_data_interval_end"]) - _utc(
        details["next_dagrun_data_interval_start"]
    ) == timedelta(hours=1)


def test_a_cron_data_interval_timetable_covers_a_day(client, registered):
    details = client.get_dag_details("ts_timetable_cron_di")

    start = _utc(details["next_dagrun_data_interval_start"])
    end = _utc(details["next_dagrun_data_interval_end"])
    assert end.astimezone(ZoneInfo("Europe/Amsterdam")).hour == 3
    # A day in the time zone has 23 or 25 hours when the clocks change.
    assert timedelta(hours=23) <= end - start <= timedelta(hours=25)


def test_a_timetable_with_several_crons_picks_the_next_of_them(client, registered):
    details = client.get_dag_details("ts_timetable_multi_cron")

    run_after = _utc(details["next_dagrun_run_after"])
    assert (run_after.hour, run_after.weekday() <= 4) in {(3, True), (9, False)}
    assert run_after.weekday() != 6
    assert _utc(details["next_dagrun_data_interval_end"]) - _utc(
        details["next_dagrun_data_interval_start"]
    ) == timedelta(minutes=10)


def test_a_delta_timetable_has_the_interval_that_was_set(client, registered):
    details = client.get_dag_details("ts_timetable_delta")

    assert _utc(details["next_dagrun_data_interval_end"]) - _utc(
        details["next_dagrun_data_interval_start"]
    ) == timedelta(hours=1)


def test_a_timetable_of_dates_runs_at_the_earliest_one_first(client, registered):
    details = client.get_dag_details("ts_timetable_events")

    assert _utc(details["next_dagrun_logical_date"]) == datetime(2099, 3, 1, 12, tzinfo=UTC)
    assert details["timetable_description"] == "Two dates"


def test_a_partitioned_cron_timetable_is_partitioned(client, registered):
    assert client.get_dag_details("ts_timetable_cron_partition")["timetable_partitioned"] is True


@pytest.mark.parametrize(
    ("dag_id", "expected"),
    [
        ("ts_assets_consumer", "ts_orders"),
        ("ts_assets_ref", "ref:ts_orders"),
        ("ts_assets_all", ("all", ["ts_orders", "ts_customers"])),
        ("ts_assets_any", ("any", ["ts_orders", ("all", ["ts_customers", "alias:ts_daily_exports"])])),
        ("ts_timetable_asset_or_time", "ts_orders"),
        ("ts_timetable_asset_and_time", ("all", ["ts_orders", "ts_customers"])),
        ("ts_partition_pairs", ("all", ["ts_hourly", "ts_raw"])),
    ],
)
def test_an_asset_schedule_keeps_its_condition(client, registered, dag_id, expected):
    assert _outline(client.get_dag_details(dag_id)["asset_expression"]) == expected


def test_the_plugin_timetable_runs_on_workdays_with_its_arguments(client, registered):
    details = client.get_dag_details(_WORKDAY)

    assert details["timetable_summary"] == "Workdays at 06:00 UTC (us holidays, grace 1:00:00)"
    logical = _utc(details["next_dagrun_logical_date"])
    assert logical.weekday() < 5
    assert (logical.month, logical.day) not in {(1, 1), (7, 4), (12, 25)}
    assert _utc(details["next_dagrun_run_after"]) - _utc(
        details["next_dagrun_data_interval_end"]
    ) == timedelta(hours=1)


def test_the_plugin_timetable_infers_the_interval_of_a_manual_run(client, runs):
    run = runs[_WORKDAY]
    info = client.get_dag_run(_WORKDAY, run.run_id)

    assert run.state == "success"
    assert _utc(info["data_interval_end"]) - _utc(info["data_interval_start"]) == timedelta(days=1)
    assert run.xcom("noop") == "ran ts_workday"


def test_a_dag_with_an_unregistered_timetable_class_is_an_import_error(client):
    def look_for_errors() -> list[dict] | None:
        return [e for e in client.list_import_errors() if _INVALID_BUNDLE_FILE in e["filename"]] or None

    errors = _wait_until(
        "the import error of the Dag with an unregistered timetable", look_for_errors, _IMPORT_ERROR_TIMEOUT
    )

    assert "TimetableNotRegistered" in errors[0]["stack_trace"]
    assert "ts_example_timetables.UnregisteredTimetable" in errors[0]["stack_trace"]
    with pytest.raises(requests.HTTPError) as exc_info:
        client.get_dag(_INVALID_DAG)
    assert exc_info.value.response.status_code == HTTPStatus.NOT_FOUND


@pytest.mark.parametrize(
    ("name", "uri", "group", "extra"),
    [
        ("ts_orders", _ORDERS_URI, "sales", {"owner": "ts"}),
        ("ts_customers", "file:///tmp/airflow-assets/Customers", "asset", {}),
        ("ts_name_only", "ts_name_only", "asset", {}),
        ("file:///tmp/airflow-assets/uri-only", "file:///tmp/airflow-assets/uri-only", "asset", {}),
        ("ts_export_1", "file:///tmp/airflow-assets/Exports/1", "asset", {"kind": "csv"}),
    ],
)
def test_airflow_registers_each_asset_as_declared_and_normalizes_its_uri(
    client, producer_run, name, uri, group, extra
):
    asset = _asset(client, name)

    assert (asset["uri"], asset["group"], asset["extra"]) == (uri, group, extra)


def test_the_producer_run_succeeds(producer_run):
    states = {task_id: ti["state"] for task_id, ti in producer_run.tis.items()}
    assert producer_run.state == "success", states
    assert set(states) == {"produce", "refresh", "export", "note", "plan"}


def test_a_task_emits_events_with_extra_and_a_partition_key(producer_run):
    events = _by_task(producer_run.events())

    produced = events["produce", "ts_orders"]
    assert produced["extra"] == {"rows": 42, "mode": "full"}
    assert produced["partition_key"] == "2026-12-01"
    refreshed = events["refresh", "ts_orders"]
    assert refreshed["extra"] == {"rows": 1, "mode": "incremental"}
    assert refreshed["partition_key"] is None
    assert refreshed["uri"] == _ORDERS_URI


def test_an_outlet_without_an_accessor_call_emits_one_default_event(producer_run):
    events = _by_task(producer_run.events())

    for key in [
        ("produce", "ts_customers"),
        ("note", "ts_name_only"),
        ("note", "file:///tmp/airflow-assets/uri-only"),
        ("note", "ts_guarded"),
    ]:
        assert events[key]["extra"] == {}, key
        assert events[key]["partition_key"] is None, key
    assert len(events) == 7


def test_an_alias_outlet_emits_an_event_for_the_asset_it_names(client, producer_run):
    event = _by_task(producer_run.events())["export", "ts_export_1"]

    assert event["extra"] == {"rows": 7}
    assert event["uri"] == "file:///tmp/airflow-assets/Exports/1"
    assert [alias["name"] for alias in _asset(client, "ts_export_1")["aliases"]] == ["ts_daily_exports"]


def test_a_task_reads_the_events_of_an_inlet_by_name_and_by_uri(producer_run):
    emitted = {event["id"] for event in producer_run.events(name_pattern="ts_orders")}

    plan = producer_run.xcom("plan")

    assert plan["byName"] == plan["byUri"]
    assert emitted <= set(plan["byName"])


@pytest.mark.parametrize("dag_id", _CONSUMERS)
def test_the_event_of_the_producer_runs_each_consumer(consumer_runs, dag_id):
    run = consumer_runs[dag_id]

    assert run.state == "success", {task_id: ti["state"] for task_id, ti in run.tis.items()}
    assert run.run_id.startswith("asset_triggered__")


def test_a_consumer_reads_the_events_that_triggered_its_run(client, consumer_runs, producer_run):
    consumed = consumer_runs["ts_assets_consumer"].xcom("consume")
    emitted = {
        (e["source_task_id"], e["partition_key"]): e["id"]
        for e in producer_run.events(name_pattern="ts_orders")
    }

    assert consumed["triggering"] == [{"extra": {"rows": 1, "mode": "incremental"}, "task": "refresh"}]
    assert consumed["firstPartitioned"] == "2026-12-01"
    assert consumed["lastFull"] == emitted["produce", "2026-12-01"]
    assert 0 < len(consumed["recent"]) <= 5
    assert consumed["newest"] in {event["id"] for event in client.list_asset_events(name_pattern="ts_orders")}


def test_a_consumer_finds_the_triggering_events_through_a_reference(consumer_runs):
    assert consumer_runs["ts_assets_ref"].xcom("consume") == {"byRef": 1, "sources": ["refresh"]}


def test_an_all_condition_runs_when_each_asset_has_an_event(consumer_runs):
    consumed = consumer_runs["ts_assets_all"].xcom("consume")

    # Events of an earlier run that waited for the other asset join this run, so a count is at least one.
    assert consumed["orders"] >= 1
    assert consumed["customers"] >= 1
    assert consumed["byUri"] == consumed["customers"]
    assert consumed["other"] == 0


def test_a_mapped_task_emits_an_event_for_each_instance(runs):
    run = runs[_MAPPED]

    events = sorted(run.events(), key=lambda event: event["source_map_index"])

    assert run.state == "success"
    assert [(e["name"], e["source_task_id"], e["source_map_index"]) for e in events] == [
        ("ts_orders", "fan", 0),
        ("ts_orders", "fan", 1),
        ("ts_orders", "fan", 2),
    ]


@pytest.mark.parametrize(("dag_id", "task_id", "message"), _UNDECLARED_CASES)
def test_an_asset_the_task_did_not_declare_fails_the_task(runs, dag_id, task_id, message):
    run = runs[dag_id]

    assert run.tis[task_id]["state"] == "failed"
    assert message in run.error(task_id)


def test_a_failing_asset_use_emits_no_event(runs):
    assert runs[_UNDECLARED_OUTLET].events() == []


def test_two_dags_that_declare_one_asset_name_keep_one_active(runs):
    states = {dag_id: runs[dag_id].state for dag_id in _DUPLICATES}

    assert sorted(states.values()) == ["failed", "success"], states
    failed = next(dag_id for dag_id, state in states.items() if state == "failed")
    assert "inactive assets" in runs[failed].error("emit")


def test_the_asset_state_store_keeps_values_of_an_asset_across_tasks(runs):
    run = runs[_STATE]

    assert run.state == "success", {task_id: ti["state"] for task_id, ti in run.tis.items()}
    assert run.xcom("cycle") == {"got": "w1", "gone": None, "cleared": None}
    assert run.xcom("reader") == {"shared": {"rows": 42, "tags": ["a", "b"]}, "missing": None}


def test_a_stub_handler_emits_the_events_of_its_python_tasks_outlets(runs):
    run = runs[_STUB]

    events = _by_task(run.events())

    assert run.state == "success"
    assert set(events) == {("emit_stub", "ts_orders"), ("emit_stub", "ts_export_stub")}
    extra = events["emit_stub", "ts_orders"]["extra"]
    assert (extra["rows"], extra["via"]) == (5, "stub")
    assert 1 <= extra["seen"] <= 3
    assert events["emit_stub", "ts_export_stub"]["uri"] == "file:///tmp/airflow-assets/exports/stub"


def test_a_stub_handler_reads_the_events_and_the_state_of_its_inlet(runs):
    run = runs[_STUB_FLOW]

    consumed = run.xcom("consume_stub")

    assert run.state == "success", {task_id: ti["state"] for task_id, ti in run.tis.items()}
    assert consumed["events"][-1] == {"extra": {"via": "stub"}, "sourceTaskId": "produce_stub"}
    assert consumed["stored"] == len(consumed["events"]) == consumed["byUri"]


def test_a_stub_outlet_declared_by_reference_emits_for_the_asset_it_names(runs):
    events = runs[_STUB_FLOW].events(name_pattern="ts_stub_quiet")

    assert {event["source_task_id"]: event["extra"] for event in events} == {
        "quiet_stub": {},
        "ref_out_stub": {"via": "ref"},
    }


def test_each_instance_of_a_mapped_stub_task_emits_an_event(runs):
    events = sorted(runs[_STUB_FLOW].events(name_pattern="ts_stub_each"), key=lambda e: e["source_map_index"])

    assert [(e["source_map_index"], e["extra"]) for e in events] == [
        (0, {"n": 1}),
        (1, {"n": 2}),
        (2, {"n": 3}),
    ]


def test_a_stub_task_without_assets_cannot_reach_them(runs):
    assert runs[_STUB_FLOW].xcom("bare_stub") == {
        "outlet": 'The reference to the asset named "ts_stub_orders" is not an outlet of this task',
        "inlet": 'The reference to the asset named "ts_stub_orders" is not an inlet of this task',
        "triggering": 0,
    }


def test_the_event_of_a_stub_task_runs_a_dag_scheduled_on_its_asset(runs, triggered_stub_run):
    reacted = triggered_stub_run.xcom("react_stub")

    assert triggered_stub_run.state == "success"
    assert reacted["caused"] == 1
    assert reacted["extra"] == [{"via": "stub"}]
    assert reacted["source"] == [_STUB_FLOW]
    assert reacted["seen"] >= 1


def test_a_task_reads_the_events_of_an_alias_inlet(reader_runs):
    run = reader_runs[_ALIAS_READER]

    assert run.state == "success", run.error("read")
    events = run.xcom("read")
    assert {"asset": "ts_export_1", "extra": {"rows": 7}, "sourceTaskId": "export"} in events
    assert {"asset": "ts_export_stub", "extra": {}, "sourceTaskId": "emit_stub"} in events


@pytest.fixture(scope="module")
def queried(reader_runs) -> dict:
    """What ``ts_assets_filters`` found with each query."""
    run = reader_runs[_FILTERS]
    assert run.state == "success", run.error("read")
    return run.xcom("read")


def test_inlet_event_queries_filter_and_order_the_events(queried):
    assert queried["ascending"] is True
    assert queried["partitioned"] >= 1
    assert queried["pattern"] >= queried["partitioned"]
    assert queried["patternMiss"] == 0
    # The filter compares text, and the extra of the producer holds a number.
    assert queried["numberExtra"] == 0
    assert queried["stringExtra"] >= 1
    assert queried["viaStub"] >= 1
    assert queried["limited"] == 2
    assert isinstance(queried["source"], str)
    assert queried["afterFuture"] == 0


def test_the_after_and_before_filters_split_the_events_at_a_time(queried):
    # `after` includes the time and `before` leaves it out, so the two cover each event once.
    assert 0 < queried["after"] < queried["all"]
    assert queried["after"] + queried["beforeMiddle"] == queried["all"]
    assert queried["afterWithOffset"] == queried["after"]


def test_a_time_filter_without_an_offset_is_refused(queried):
    assert "must be an ISO 8601 date and time with an offset" in queried["naiveTime"]


@dataclass
class _Partitions:
    day: date
    runs: dict[str, list[dict]]

    def keys(self, dag_id: str) -> set[str | None]:
        return {run["partition_key"] for run in self.runs[dag_id]}


def _wait_for_partition_runs(client: AirflowClient, dag_id: str, keys: set[str]) -> list[dict]:
    """The runs of *dag_id* for *keys*, once each key has one and every such run ended."""

    def look() -> list[dict] | None:
        found = [
            run
            for run in client.list_dag_runs(dag_id, order_by="-run_after")["dag_runs"]
            if run["partition_key"] in keys
        ]
        if {run["partition_key"] for run in found} == keys and all(
            run["state"] in {"success", "failed"} for run in found
        ):
            return found
        return None

    return _wait_until(f"runs of {dag_id} for {sorted(keys)}", look)


@pytest.fixture(scope="module")
def partitions(client, registered) -> _Partitions:
    """Send partitioned events through the REST API, and collect the runs that Airflow creates for them."""
    day = date(2030, 1, 1) + timedelta(days=SystemRandom().randrange(3000))
    hours = [f"{day}T10", f"{day}T11"]
    monday = day - timedelta(days=day.weekday())
    week = {str(monday + timedelta(days=offset)) for offset in range(7)}

    def send(asset_name: str, keys: list[str]) -> None:
        asset_id = _asset_id(client, asset_name)
        for key in keys:
            client.create_asset_event(asset_id, partition_key=key)

    send("ts_hourly", hours)
    send("ts_raw", [str(day)])
    send("ts_regional", [f"{day}T10|eu"])
    send("ts_weekly", [str(day)])
    send("ts_daily", [str(day)])

    expected = {
        "ts_partition_identity": set(hours),
        "ts_partition_consumer": {str(day)},
        "ts_partition_pairs": {str(day)},
        "ts_partition_product": {f"{day}|eu"},
        "ts_partition_rollup": {str(day)},
        "ts_partition_fanout": week,
        "ts_partition_plugin": {_fiscal_quarter(day)},
    }
    found = {dag_id: _wait_for_partition_runs(client, dag_id, keys) for dag_id, keys in expected.items()}
    # Every other Dag had its turn, so a Dag that still waits for the other hours of the day has no run.
    found[_WAITING_PARTITION_DAG] = [
        run
        for run in client.list_dag_runs(_WAITING_PARTITION_DAG, order_by="-run_after")["dag_runs"]
        if run["partition_key"] == str(day)
    ]
    return _Partitions(day=day, runs=found)


def _fiscal_quarter(day: date, start_month: int = 4) -> str:
    """The key ``FiscalQuarterMapper`` maps a day to, for a fiscal year that starts in *start_month*."""
    quarter = (day.month - start_month) % 12 // 3 + 1
    return f"FY{day.year + (1 if day.month >= start_month else 0)}-Q{quarter}"


@pytest.mark.parametrize("dag_id", _PARTITION_DAGS)
def test_every_partitioned_run_succeeds_and_is_an_asset_run(partitions, dag_id):
    runs = partitions.runs[dag_id]

    assert runs
    assert {run["state"] for run in runs} == {"success"}
    assert {run["run_type"] for run in runs} == {"asset_triggered"}


def test_an_identity_mapper_keeps_the_key_of_the_event(partitions):
    assert partitions.keys("ts_partition_identity") == {f"{partitions.day}T10", f"{partitions.day}T11"}


def test_a_start_of_day_mapper_turns_each_hour_into_its_day(partitions):
    runs = partitions.runs["ts_partition_consumer"]

    assert {run["partition_key"] for run in runs} == {str(partitions.day)}
    assert {_utc(run["partition_date"]) for run in runs} == {
        datetime.combine(partitions.day, datetime.min.time(), UTC)
    }


def test_a_mapper_for_each_asset_waits_for_every_asset(partitions):
    assert partitions.keys("ts_partition_pairs") == {str(partitions.day)}


def test_a_product_mapper_joins_the_keys_it_maps(partitions):
    assert partitions.keys("ts_partition_product") == {f"{partitions.day}|eu"}


def test_a_rollup_runs_once_enough_hours_arrived_and_a_stricter_one_waits(partitions):
    assert partitions.keys("ts_partition_rollup") == {str(partitions.day)}
    assert partitions.runs[_WAITING_PARTITION_DAG] == []


def test_a_fan_out_mapper_starts_a_run_for_each_day_of_the_week(partitions):
    monday = partitions.day - timedelta(days=partitions.day.weekday())

    assert partitions.keys("ts_partition_fanout") == {
        str(monday + timedelta(days=offset)) for offset in range(7)
    }


def test_a_mapper_from_a_plugin_maps_the_key(partitions):
    assert partitions.keys("ts_partition_plugin") == {_fiscal_quarter(partitions.day)}


def test_a_watcher_runs_the_consumer_when_its_trigger_fires(client, registered, compose_instance):
    def known_runs() -> set[str]:
        return {
            run["dag_run_id"]
            for run in client.list_dag_runs(_WATCH_CONSUMER, order_by="-run_after")["dag_runs"]
        }

    before = known_runs()
    # The trigger runs in the triggerer, so the file it waits for belongs there.
    _, stderr, exit_code = compose_instance.exec_in_container(
        command=["bash", "-c", f"mkdir -p {_WATCH_FILE.rsplit('/', 1)[0]} && touch {_WATCH_FILE}"],
        service_name="airflow-triggerer",
    )
    assert exit_code == 0, stderr

    new_run = _wait_until("a run of the watcher's consumer", lambda: next(iter(known_runs() - before), None))
    state = client.wait_for_dag_run(dag_id=_WATCH_CONSUMER, run_id=new_run, timeout=_TS_TASK_TIMEOUT)
    [event] = [
        e for e in client.get_upstream_asset_events(_WATCH_CONSUMER, new_run) if e["name"] == "ts_incoming"
    ]

    assert state == "success"
    assert event["source_task_id"] is None
    assert event["extra"]["from_trigger"] is True
    assert (
        client.get_xcom_value(_WATCH_CONSUMER, "consume", new_run, "return_value")["value"]
        == "ran ts_watch_consumer"
    )
