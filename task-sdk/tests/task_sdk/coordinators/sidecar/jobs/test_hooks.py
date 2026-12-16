#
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
"""How the sidecar calls the task instance hooks of the listeners, for a task that a language SDK runs."""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Any
from unittest.mock import patch

import pluggy
import pytest
from pydantic import ValidationError
from uuid6 import uuid7

from airflow.executors.workloads.task import TaskInstanceDTO
from airflow.sdk import Asset, AssetAlias
from airflow.sdk._shared.listeners.listener import ListenerManager
from airflow.sdk._shared.listeners.spec import lifecycle, taskinstance
from airflow.sdk.api.datamodels._generated import AssetProfile, TaskInstance, TaskInstanceState
from airflow.sdk.bases.operator import DEFAULT_OWNER
from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.comms import (
    SidecarCallDone,
    SidecarCallFailed,
    is_timeout_failure,
)
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import hooks, xcom
from airflow.sdk.coordinators._sidecar.jobs.hooks import (
    BeforeStopping,
    HookDone,
    ListenerHookError,
    OnStarting,
    OnTaskInstanceFailed,
    OnTaskInstanceRunning,
    OnTaskInstanceSkipped,
    OnTaskInstanceSuccess,
    SidecarHookCall,
    TaskInstanceHookCall,
    _PlaceholderTimetable,
    router,
)
from airflow.sdk.coordinators._sidecar.process import answer_call, build_decoder, read_reply
from airflow.sdk.execution_time.comms import PlaceholderDag, TaskStarted
from airflow.sdk.execution_time.task_runner import TaskRunnerMarker

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

hookimpl = pluggy.HookimplMarker("airflow")

_START = datetime(2026, 12, 15, 10, 0, 5, tzinfo=UTC)
_END = datetime(2026, 12, 15, 10, 3, 0, tzinfo=UTC)
_CRON: dict[str, Any] = {
    "__type": "airflow.timetables.trigger.CronTriggerTimetable",
    "__var": {"expression": "0 3 * * *", "timezone": "UTC", "interval": 0.0, "run_immediately": False},
}


class _Listener:
    """Records the hooks it gets, and what a listener reads of the task instance in each."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    @hookimpl
    def on_starting(self, component):
        self.calls.append(("on_starting", {"component": component}))

    @hookimpl
    def before_stopping(self, component):
        self.calls.append(("before_stopping", {"component": component}))

    @hookimpl
    def on_task_instance_running(self, previous_state, task_instance):
        self.calls.append(("on_task_instance_running", self._read(previous_state, task_instance)))

    @hookimpl
    def on_task_instance_success(self, previous_state, task_instance):
        self.calls.append(("on_task_instance_success", self._read(previous_state, task_instance)))

    @hookimpl
    def on_task_instance_failed(self, previous_state, task_instance, error):
        self.calls.append(
            ("on_task_instance_failed", {**self._read(previous_state, task_instance), "error": error})
        )

    @hookimpl
    def on_task_instance_skipped(self, previous_state, task_instance):
        self.calls.append(("on_task_instance_skipped", self._read(previous_state, task_instance)))

    @staticmethod
    def _read(previous_state, ti) -> dict[str, Any]:
        task = ti.task
        outlet_events = ti.get_template_context()["outlet_events"]
        return {
            "previous_state": previous_state,
            "state": ti.state,
            "ids": (ti.dag_id, ti.task_id, ti.run_id, ti.try_number, ti.map_index),
            "start_date": ti.start_date,
            "end_date": ti.end_date,
            "max_tries": ti.max_tries,
            "task_type": task.task_type,
            "owner": task.owner,
            "map_index_template": task.map_index_template,
            "inlets": task.inlets,
            "outlets": task.outlets,
            "dag_id": task.dag.dag_id,
            "dag_owner": task.dag.owner,
            "tags": sorted(task.dag.tags),
            "fileloc": task.dag.fileloc,
            "timetable": task.dag.timetable.serialize(),
            "summary": task.dag.timetable.summary,
            "dag_run": ti.get_template_context()["dag_run"].run_id,
            "outlet_events": {
                str(key): (accessor.extra, accessor.partition_keys, accessor.asset_alias_events)
                for key, accessor in outlet_events._dict.items()
            },
        }

    def read(self, hook: str) -> dict[str, Any]:
        [(_, seen)] = [call for call in self.calls if call[0] == hook]
        return seen


@pytest.fixture
def listener() -> _Listener:
    return _Listener()


@pytest.fixture
def ctx(listener) -> SidecarContext:
    manager = ListenerManager()
    manager.add_hookspecs(lifecycle)
    manager.add_hookspecs(taskinstance)
    manager.add_listener(listener)
    return SidecarContext(listener_manager=manager)


def _started(**fields: Any) -> TaskStarted:
    return TaskStarted(
        **{
            "task_type": "Task",
            "owner": "bob",
            "map_index_template": "{{ ti.map_index }}",
            "dag": PlaceholderDag(owner="alice", tags=["etl", "eu"], timetable=_CRON),
            **fields,
        }
    )


def _fields(make_ti_context, started: TaskStarted | None = None, **ti_fields: Any) -> dict[str, Any]:
    return {
        "timeout_seconds": 5.0,
        "ti": TaskInstance(
            id=uuid7(),
            dag_version_id=uuid7(),
            task_id="load",
            dag_id="daily_report",
            run_id="manual__2026-12-15",
            try_number=2,
            map_index=3,
            queue="typescript",
            **ti_fields,
        ),
        "ti_context": make_ti_context(dag_id="daily_report", run_id="manual__2026-12-15", max_tries=4),
        "start_date": _START,
        "dag_rel_path": "dags/daily_report.ts",
        "started": started or _started(),
    }


def _handle(call: SidecarHookCall, ctx: SidecarContext) -> HookDone:
    return hooks.router.handlers[type(call)](call, ctx)


def test_the_job_takes_every_hook_call_next_to_the_xcom_job():
    assert set(router.handlers) == {
        OnStarting,
        BeforeStopping,
        OnTaskInstanceRunning,
        OnTaskInstanceSuccess,
        OnTaskInstanceFailed,
        OnTaskInstanceSkipped,
    }
    assert len(SidecarApp.build(xcom.router, router).call_types) == len(xcom.router.handlers) + 6


@pytest.mark.parametrize("make_call", [OnStarting, BeforeStopping], ids=lambda call_type: call_type.__name__)
def test_the_lifecycle_hooks_get_the_task_runner_as_the_component(ctx, listener, make_call):
    assert _handle(make_call(timeout_seconds=5.0), ctx) == HookDone()

    [(hook, kwargs)] = listener.calls
    assert hook == {OnStarting: "on_starting", BeforeStopping: "before_stopping"}[make_call]
    assert isinstance(kwargs["component"], TaskRunnerMarker)


def test_running_gives_the_listener_the_task_instance_that_the_runtime_described(
    ctx, listener, make_ti_context
):
    fields = _fields(
        make_ti_context,
        _started(
            inlets=[AssetProfile(name="raw", uri="s3://bucket/raw/", type="Asset")],
            outlets=[AssetProfile(name="clean", uri="gs://bucket/clean/", type="Asset")],
        ),
    )

    _handle(OnTaskInstanceRunning(**fields), ctx)

    seen = listener.read("on_task_instance_running")
    assert seen == {
        "previous_state": TaskInstanceState.QUEUED,
        "state": TaskInstanceState.RUNNING,
        "ids": ("daily_report", "load", "manual__2026-12-15", 2, 3),
        "start_date": _START,
        "end_date": None,
        "max_tries": 4,
        "task_type": "Task",
        "owner": "bob",
        "map_index_template": "{{ ti.map_index }}",
        "inlets": [Asset(name="raw", uri="s3://bucket/raw")],
        "outlets": [Asset(name="clean", uri="gs://bucket/clean")],
        "dag_id": "daily_report",
        "dag_owner": "alice",
        "tags": ["etl", "eu"],
        "fileloc": "dags/daily_report.ts",
        "timetable": _CRON["__var"],
        "summary": "0 3 * * *",
        "dag_run": "manual__2026-12-15",
        "outlet_events": {},
    }


def test_the_declared_assets_get_the_form_that_python_stores(ctx, listener, make_ti_context):
    started = _started(
        inlets=[
            AssetProfile(name="raw", uri="s3://bucket/raw//", type="Asset"),
            AssetProfile(name="by_name", type="AssetNameRef"),
            AssetProfile(uri="s3://bucket/by-uri", type="AssetUriRef"),
        ],
        outlets=[AssetProfile(name="alias", type="AssetAlias")],
    )

    _handle(OnTaskInstanceRunning(**_fields(make_ti_context, started)), ctx)

    seen = listener.read("on_task_instance_running")
    assert [type(asset).__name__ for asset in seen["inlets"]] == ["Asset", "AssetNameRef", "AssetUriRef"]
    assert seen["inlets"][0].uri == Asset(name="raw", uri="s3://bucket/raw//").uri
    assert seen["outlets"] == [AssetAlias(name="alias")]


def test_a_declared_asset_of_an_unknown_type_fails_the_hook(ctx, listener, make_ti_context):
    started = _started(inlets=[AssetProfile(name="x", type="Dataset")])

    with pytest.raises(ValueError, match="'Dataset' is not the type of an asset"):
        _handle(OnTaskInstanceRunning(**_fields(make_ti_context, started)), ctx)

    assert listener.calls == []


def test_a_task_without_an_owner_has_the_default_one_and_a_dag_without_one_has_the_owner_of_its_task(
    ctx, listener, make_ti_context
):
    started = _started(owner=None, dag=PlaceholderDag(timetable=_CRON))

    _handle(OnTaskInstanceRunning(**_fields(make_ti_context, started)), ctx)

    seen = listener.read("on_task_instance_running")
    assert (seen["owner"], seen["dag_owner"]) == (DEFAULT_OWNER, DEFAULT_OWNER)


def test_the_task_type_is_the_one_the_runtime_reported(ctx, listener, make_ti_context):
    _handle(OnTaskInstanceRunning(**_fields(make_ti_context, _started(task_type="S3KeySensor"))), ctx)

    assert listener.read("on_task_instance_running")["task_type"] == "S3KeySensor"


def test_success_gives_the_listener_the_outlet_events_the_task_reported(ctx, listener, make_ti_context):
    events: list[dict[str, Any]] = [
        {"dest_asset_key": {"name": "clean", "uri": "gs://bucket/clean"}, "extra": {"rows": 3}},
        {
            "dest_asset_key": {"name": "daily", "uri": "gs://bucket/daily"},
            "extra": {},
            "partition_key": "2026-12-15",
        },
        {
            "dest_asset_key": {"name": "daily", "uri": "gs://bucket/daily"},
            "extra": {},
            "partition_key": "2026-12-16",
        },
        {
            "source_alias_name": "alias",
            "dest_asset_key": {"name": "late", "uri": "gs://bucket/late"},
            "dest_asset_extra": {"owner": "etl"},
            "extra": {"rows": 7},
        },
    ]

    _handle(OnTaskInstanceSuccess(**_fields(make_ti_context), end_date=_END, outlet_events=events), ctx)

    seen = listener.read("on_task_instance_success")
    assert (seen["previous_state"], seen["state"], seen["end_date"]) == (
        TaskInstanceState.RUNNING,
        TaskInstanceState.SUCCESS,
        _END,
    )
    clean, daily, alias = seen["outlet_events"].values()
    assert clean == ({"rows": 3}, set(), [])
    assert daily == ({}, {"2026-12-15", "2026-12-16"}, [])
    [event] = alias[2]
    assert (event.source_alias_name, event.dest_asset_key.uri, event.dest_asset_extra, event.extra) == (
        "alias",
        "gs://bucket/late",
        {"owner": "etl"},
        {"rows": 7},
    )


def test_success_without_outlet_events_gives_the_listener_none(ctx, listener, make_ti_context):
    _handle(OnTaskInstanceSuccess(**_fields(make_ti_context), end_date=_END), ctx)

    assert listener.read("on_task_instance_success")["outlet_events"] == {}


@pytest.mark.parametrize("state", [TaskInstanceState.FAILED, TaskInstanceState.UP_FOR_RETRY])
def test_failed_gives_the_listener_the_state_and_the_error(ctx, listener, make_ti_context, state):
    call = OnTaskInstanceFailed(**_fields(make_ti_context), state=state, end_date=_END, error="no rows")

    _handle(call, ctx)

    seen = listener.read("on_task_instance_failed")
    assert (seen["previous_state"], seen["state"], seen["end_date"], seen["error"]) == (
        TaskInstanceState.RUNNING,
        state,
        _END,
        "no rows",
    )


def test_failed_without_an_error_gives_the_listener_none(ctx, listener, make_ti_context):
    call = OnTaskInstanceFailed(**_fields(make_ti_context), state=TaskInstanceState.FAILED, end_date=_END)

    _handle(call, ctx)

    assert listener.read("on_task_instance_failed")["error"] is None


@pytest.mark.parametrize("state", [TaskInstanceState.SUCCESS, TaskInstanceState.RUNNING, "skipped"])
def test_failed_takes_only_a_failed_or_retried_state(make_ti_context, state):
    with pytest.raises(ValidationError, match="state"):
        OnTaskInstanceFailed(**_fields(make_ti_context), state=state, end_date=_END)


def test_skipped_gives_the_listener_the_skipped_task_instance(ctx, listener, make_ti_context):
    _handle(OnTaskInstanceSkipped(**_fields(make_ti_context), end_date=_END), ctx)

    seen = listener.read("on_task_instance_skipped")
    assert (seen["previous_state"], seen["state"], seen["end_date"]) == (
        TaskInstanceState.RUNNING,
        TaskInstanceState.SKIPPED,
        _END,
    )


def test_the_task_instance_may_come_from_the_workers_dto(ctx, listener, make_ti_context):
    fields = _fields(make_ti_context)
    ti = fields["ti"]
    fields["ti"] = TaskInstanceDTO(
        id=ti.id,
        dag_version_id=ti.dag_version_id,
        task_id=ti.task_id,
        dag_id=ti.dag_id,
        run_id=ti.run_id,
        try_number=ti.try_number,
        map_index=ti.map_index,
        pool_slots=1,
        queue=ti.queue,
        priority_weight=1,
    )

    _handle(OnTaskInstanceRunning(**fields), ctx)

    assert listener.read("on_task_instance_running")["ids"] == (
        "daily_report",
        "load",
        "manual__2026-12-15",
        2,
        3,
    )


def test_a_listener_that_raises_fails_the_call_and_the_fallback_is_an_empty_reply(ctx, make_ti_context):
    class Boom:
        @hookimpl
        def on_task_instance_running(self, previous_state, task_instance):
            raise RuntimeError("listener down")

    ctx.get_listener_manager().add_listener(Boom())
    call = OnTaskInstanceRunning(**_fields(make_ti_context))

    answer = answer_call(hooks.router.handlers[OnTaskInstanceRunning], call, ctx)

    assert answer == SidecarCallFailed(error="RuntimeError: listener down")
    assert call.get_fallback(answer.error) == HookDone()
    assert call.error_type is ListenerHookError


def test_a_listener_that_runs_past_the_timeout_fails_the_call(ctx, make_ti_context):
    class Slow:
        @hookimpl
        def before_stopping(self, component):
            time.sleep(30)

    ctx.get_listener_manager().add_listener(Slow())
    call = BeforeStopping(timeout_seconds=0.2)

    started = time.monotonic()
    answer = answer_call(hooks.router.handlers[BeforeStopping], call, ctx)

    assert time.monotonic() - started < 5
    assert isinstance(answer, SidecarCallFailed)
    assert is_timeout_failure(answer.error)
    assert call.get_timeout() == 0.2
    assert call.get_fallback(answer.error) == HookDone()


@pytest.mark.parametrize(
    ("call_type", "extra"),
    [
        pytest.param(OnTaskInstanceRunning, {}, id="running"),
        pytest.param(OnTaskInstanceSuccess, {"end_date": _END}, id="success"),
        pytest.param(
            OnTaskInstanceFailed,
            {"end_date": _END, "state": TaskInstanceState.FAILED, "error": "boom"},
            id="failed",
        ),
        pytest.param(OnTaskInstanceSkipped, {"end_date": _END}, id="skipped"),
    ],
)
def test_a_hook_builds_nothing_when_no_listener_is_registered(call_type, extra, make_ti_context):
    manager = ListenerManager()
    manager.add_hookspecs(lifecycle)
    manager.add_hookspecs(taskinstance)
    ctx = SidecarContext(listener_manager=manager)

    with patch.object(hooks, "_build_task_instance", autospec=True) as build:
        answer = _handle(call_type(**_fields(make_ti_context), **extra), ctx)

    assert answer == HookDone()
    build.assert_not_called()


def test_a_hook_answers_an_empty_reply(ctx, make_ti_context):
    call = OnTaskInstanceRunning(**_fields(make_ti_context))

    answer = answer_call(hooks.router.handlers[OnTaskInstanceRunning], call, ctx)

    assert isinstance(answer, SidecarCallDone)
    assert read_reply(call, answer) == HookDone()


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf")])
def test_a_timeout_that_is_not_a_positive_number_is_refused(timeout):
    with pytest.raises(ValidationError, match="timeout_seconds"):
        BeforeStopping(timeout_seconds=timeout)


def test_every_call_reaches_the_sidecar_as_it_was_sent(make_ti_context):
    fields = _fields(make_ti_context)
    calls = [
        OnStarting(timeout_seconds=5.0),
        BeforeStopping(timeout_seconds=5.0),
        OnTaskInstanceRunning(**fields),
        OnTaskInstanceSuccess(
            **fields,
            end_date=_END,
            outlet_events=[{"dest_asset_key": {"name": "a", "uri": "gs://b/a"}, "extra": {"n": 1}}],
        ),
        OnTaskInstanceFailed(**fields, state=TaskInstanceState.UP_FOR_RETRY, end_date=_END, error="x"),
        OnTaskInstanceSkipped(**fields, end_date=_END),
    ]
    decoder = build_decoder(SidecarApp.build(router))

    for call in calls:
        assert decoder.validate_python(call.model_dump(mode="json")) == call


def test_a_task_hook_call_leaves_its_payload_out_of_its_repr(make_ti_context):
    call = OnTaskInstanceFailed(
        **_fields(make_ti_context), state=TaskInstanceState.FAILED, end_date=_END, error="password=hunter2"
    )

    assert "hunter2" not in repr(call)
    assert "ti_context" not in repr(call)
    assert issubclass(OnTaskInstanceFailed, TaskInstanceHookCall)


class TestPlaceholderTimetable:
    def test_serializes_to_the_form_that_a_python_dag_gives(self):
        assert _PlaceholderTimetable(_CRON).serialize() == _CRON["__var"]

    def test_serializes_a_timetable_without_a_type_as_it_is(self):
        assert _PlaceholderTimetable({"expression": "@daily"}).serialize() == {"expression": "@daily"}

    def test_has_the_summary_that_core_gives(self):
        assert _PlaceholderTimetable(_CRON).summary == "0 3 * * *"

    @pytest.mark.parametrize(
        ("serialized", "summary"),
        [
            pytest.param(
                {"__type": "acme.timetables.WorkdayTimetable", "__var": {}}, "WorkdayTimetable", id="class"
            ),
            pytest.param({}, "Unknown", id="none"),
        ],
    )
    def test_has_the_class_name_where_core_cannot_decode_it(self, serialized, summary):
        assert _PlaceholderTimetable(serialized).summary == summary

    def test_is_never_scheduled(self):
        assert _PlaceholderTimetable(_CRON).can_be_scheduled is False


class TestContext:
    def test_loads_the_listeners_of_the_plugins_on_the_first_call_only(self):
        manager = ListenerManager()

        with patch("airflow.sdk.listener.get_listener_manager", autospec=True, return_value=manager) as load:
            ctx = SidecarContext()
            assert ctx.listener_manager is None
            assert ctx.get_listener_manager() is manager
            assert ctx.get_listener_manager() is manager

        load.assert_called_once_with()

    def test_keeps_the_listeners_it_was_given(self):
        manager = ListenerManager()

        with patch("airflow.sdk.listener.get_listener_manager", autospec=True) as load:
            assert SidecarContext(listener_manager=manager).get_listener_manager() is manager

        load.assert_not_called()
