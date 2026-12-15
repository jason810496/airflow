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
"""Tests for the callback and task start messages a Lang SDK runtime exchanges with its supervisor."""

from __future__ import annotations

import uuid

import msgspec
import pytest
from pydantic import TypeAdapter, ValidationError

from airflow.sdk import timezone
from airflow.sdk.api.datamodels._generated import (
    AssetProfile,
    BundleInfo,
    DagRun,
    DagRunState,
    DagRunType,
    TaskInstance,
    TaskInstanceState,
)
from airflow.sdk.execution_time.comms import (
    DagCallbackStartupDetails,
    DeadlineCallbackStartupDetails,
    DeadlineInfo,
    PlaceholderDag,
    RetryTask,
    TaskCallbackStartupDetails,
    TaskStarted,
    TaskState,
    ToSupervisor,
    ToTask,
)

NOW = timezone.parse("2026-12-15T10:00:00Z")


def _base() -> dict:
    return {
        "dag_rel_path": "reports.ts",
        "bundle_info": BundleInfo(name="dags", version="abc"),
        "start_date": NOW,
        "dag_id": "daily_report",
        "run_id": "manual__2026-12-15",
        "sentry_integration": "",
    }


def _ti() -> TaskInstance:
    return TaskInstance(
        id=uuid.uuid4(),
        task_id="load",
        dag_id="daily_report",
        run_id="manual__2026-12-15",
        try_number=1,
        dag_version_id=uuid.uuid4(),
    )


def _dag_run(state: DagRunState = DagRunState.FAILED) -> DagRun:
    return DagRun(
        dag_id="daily_report",
        run_id="manual__2026-12-15",
        logical_date=NOW,
        data_interval_start=NOW,
        data_interval_end=NOW,
        run_after=NOW,
        start_date=NOW,
        end_date=None,
        run_type=DagRunType.MANUAL,
        state=state,
        consumed_asset_events=[],
        partition_key=None,
    )


def _round_trip(union, body):
    wire = msgspec.msgpack.decode(msgspec.msgpack.encode(body.model_dump(mode="json")))
    return TypeAdapter(union).validate_python(wire)


class TestCallbackStartupDetails:
    def test_task_callback_round_trips(self):
        msg = TaskCallbackStartupDetails(
            **_base(), ti=_ti(), state=TaskInstanceState.UP_FOR_RETRY, error="heartbeat timeout"
        )

        decoded = _round_trip(ToTask, msg)

        assert isinstance(decoded, TaskCallbackStartupDetails)
        assert decoded == msg
        assert decoded.ti_context is None

    def test_dag_callback_round_trips(self):
        msg = DagCallbackStartupDetails(
            **_base(), dag_run=_dag_run(), state=DagRunState.FAILED, reason="task failed"
        )

        decoded = _round_trip(ToTask, msg)

        assert isinstance(decoded, DagCallbackStartupDetails)
        assert decoded == msg

    def test_dag_callback_may_have_no_dag_run(self):
        msg = DagCallbackStartupDetails(**_base(), state=DagRunState.SUCCESS)

        decoded = _round_trip(ToTask, msg)

        assert decoded.dag_run is None
        assert decoded.reason is None

    def test_deadline_callback_round_trips(self):
        msg = DeadlineCallbackStartupDetails(
            **_base(),
            dag_run=_dag_run(DagRunState.RUNNING),
            path="example.com/reports.Escalate",
            deadline=DeadlineInfo(id=uuid.uuid4(), deadline_time=NOW),
        )

        decoded = _round_trip(ToTask, msg)

        assert isinstance(decoded, DeadlineCallbackStartupDetails)
        assert decoded == msg
        assert decoded.path == "example.com/reports.Escalate"

    @pytest.mark.parametrize("state", [TaskInstanceState.FAILED, TaskInstanceState.UP_FOR_RETRY])
    def test_task_callback_accepts_the_states_with_a_callback(self, state):
        assert TaskCallbackStartupDetails(**_base(), ti=_ti(), state=state).state == state

    @pytest.mark.parametrize(
        "state",
        [
            TaskInstanceState.SUCCESS,
            TaskInstanceState.SKIPPED,
            TaskInstanceState.UPSTREAM_FAILED,
            TaskInstanceState.RUNNING,
        ],
    )
    def test_task_callback_rejects_any_other_state(self, state):
        with pytest.raises(ValidationError):
            TaskCallbackStartupDetails(**_base(), ti=_ti(), state=state)

    def test_task_callback_needs_a_state(self):
        with pytest.raises(ValidationError):
            TaskCallbackStartupDetails(**_base(), ti=_ti())

    @pytest.mark.parametrize("state", [DagRunState.SUCCESS, DagRunState.FAILED])
    def test_dag_callback_accepts_success_and_failed(self, state):
        assert DagCallbackStartupDetails(**_base(), state=state).state == state

    @pytest.mark.parametrize("state", [DagRunState.RUNNING, DagRunState.QUEUED])
    def test_dag_callback_rejects_any_other_state(self, state):
        with pytest.raises(ValidationError):
            DagCallbackStartupDetails(**_base(), state=state)

    def test_deadline_callback_needs_a_dag_run_and_a_deadline(self):
        with pytest.raises(ValidationError):
            DeadlineCallbackStartupDetails(**_base(), path="p.Escalate")

    def test_each_message_decodes_to_its_own_class_by_type(self):
        wires = {
            "TaskCallbackStartupDetails": TaskCallbackStartupDetails(
                **_base(), ti=_ti(), state=TaskInstanceState.FAILED
            ),
            "DagCallbackStartupDetails": DagCallbackStartupDetails(**_base(), state=DagRunState.SUCCESS),
            "DeadlineCallbackStartupDetails": DeadlineCallbackStartupDetails(
                **_base(),
                dag_run=_dag_run(),
                path="p.Escalate",
                deadline=DeadlineInfo(id=uuid.uuid4(), deadline_time=NOW),
            ),
        }

        for name, msg in wires.items():
            assert msg.type == name
            assert type(_round_trip(ToTask, msg)).__name__ == name


class TestTaskStarted:
    def test_round_trips_with_every_field(self):
        msg = TaskStarted(
            task_type="ExtractOperator",
            owner="data-team",
            map_index_template="{{ task.task_id }}",
            inlets=[AssetProfile(name="raw", uri="s3://bucket/raw", type="Asset")],
            outlets=[AssetProfile(name="clean", type="AssetNameRef")],
            dag=PlaceholderDag(
                owner="data-team",
                tags=["etl"],
                timetable={"__type": "airflow.timetables.simple.NullTimetable"},
            ),
        )

        decoded = _round_trip(ToSupervisor, msg)

        assert isinstance(decoded, TaskStarted)
        assert decoded == msg

    def test_optional_fields_default_to_empty(self):
        msg = TaskStarted(task_type="Task", dag=PlaceholderDag(timetable={}))

        decoded = _round_trip(ToSupervisor, msg)

        assert decoded.owner is None
        assert decoded.map_index_template is None
        assert decoded.inlets == []
        assert decoded.outlets == []
        assert decoded.dag.owner is None
        assert decoded.dag.tags == []

    def test_needs_a_task_type_and_a_dag(self):
        with pytest.raises(ValidationError):
            TaskStarted.model_validate({"task_type": "Task"})
        with pytest.raises(ValidationError):
            TaskStarted.model_validate({"dag": {"timetable": {}}})

    def test_dag_needs_a_timetable(self):
        with pytest.raises(ValidationError):
            PlaceholderDag.model_validate({"owner": "data-team"})


class TestErrorOfTheFinalMessage:
    def test_task_state_carries_the_error(self):
        msg = TaskState(
            state=TaskInstanceState.FAILED, end_date=NOW, retry_reason="short", error="long error"
        )

        decoded = _round_trip(ToSupervisor, msg)

        assert decoded.error == "long error"
        assert decoded.retry_reason == "short"

    def test_retry_task_carries_the_error(self):
        msg = RetryTask(end_date=NOW, retry_reason="short", error="long error")

        decoded = _round_trip(ToSupervisor, msg)

        assert isinstance(decoded, RetryTask)
        assert decoded.error == "long error"

    def test_the_error_is_optional(self):
        assert TaskState(state=TaskInstanceState.FAILED).error is None
        assert RetryTask(end_date=NOW).error is None
