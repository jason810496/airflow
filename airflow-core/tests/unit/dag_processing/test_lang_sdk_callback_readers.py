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
"""What the Dag processor reads from the callbacks and deadline alerts a language SDK writes, and refuses."""

from __future__ import annotations

import datetime
import re
from typing import Any

import pytest

from airflow.dag_processing.post_parse.callbacks import (
    DeclaredAlert,
    PythonCallback,
    PythonReference,
    iter_declared_callbacks,
    read_deadline_alerts,
)
from airflow.sdk.definitions.callback import DeadlineAlertCallback
from airflow.serialization.definitions.deadline import SerializedReferenceModels as Models

NOTIFY = "my_plugin.alerts.notify"
SEND = "my_plugin.alerts.send"


def sync(path: str = NOTIFY, **fields: Any) -> dict[str, Any]:
    return {"kind": "python_sync", "path": path, "kwargs": {}, "executor": None, "queue": None, **fields}


def task(task_id: str = "load", **fields: Any) -> dict[str, Any]:
    return {"__var": {"task_id": task_id, **fields}}


def dag(*tasks: dict[str, Any], **fields: Any) -> dict[str, Any]:
    return {"dag_id": "daily_report", "tasks": list(tasks), **fields}


def alert(**fields: Any) -> dict[str, Any]:
    return {
        "name": "sla",
        "reference": {"kind": "dag_run_queued_at"},
        "interval": 3600,
        "callback": {"kind": "sdk_function", "path": "reports.escalate"},
        **fields,
    }


def read_alert(**fields: Any) -> DeclaredAlert:
    [read] = read_deadline_alerts({"deadline": [alert(**fields)]})
    return read


class TestCallbackDefs:
    def test_the_references_of_a_dag_and_of_each_task_are_found_in_the_order_they_run(self):
        raw = dag(
            task("extract", has_on_retry_callback=True, callback_defs={"on_retry_callback": [sync(SEND)]}),
            task(
                "load",
                has_on_failure_callback=True,
                callback_defs={"on_failure_callback": [sync("a.first"), sync("b.second", kwargs={"k": 1})]},
            ),
            has_on_success_callback=True,
            callback_defs={"on_success_callback": [sync(kwargs={"channel": "#ops"})]},
        )

        found = list(iter_declared_callbacks(raw))

        assert [list(declared.callbacks) for declared in found] == [
            ["on_success_callback"],
            ["on_retry_callback"],
            ["on_failure_callback"],
        ]
        assert found[0].owner is raw
        assert found[1].owner is raw["tasks"][0]["__var"]
        assert found[0].callbacks["on_success_callback"] == [
            PythonCallback(
                location="/callback_defs/on_success_callback/0",
                is_async=False,
                path=NOTIFY,
                kwargs={"channel": "#ops"},
                executor=None,
                queue=None,
            )
        ]
        assert [(c.location, c.path) for c in found[2].callbacks["on_failure_callback"]] == [
            ("/tasks/1/__var/callback_defs/on_failure_callback/0", "a.first"),
            ("/tasks/1/__var/callback_defs/on_failure_callback/1", "b.second"),
        ]

    def test_a_mapped_task_keeps_its_references_and_flags_in_its_partial_arguments(self):
        partial = {
            "has_on_failure_callback": True,
            "callback_defs": {"on_failure_callback": [sync(SEND)]},
        }
        raw = dag(task("load", _is_mapped=True, partial_kwargs=partial))

        [declared] = iter_declared_callbacks(raw)

        assert declared.owner is partial
        [callback] = declared.callbacks["on_failure_callback"]
        assert callback.location == "/tasks/0/__var/partial_kwargs/callback_defs/on_failure_callback/0"

    def test_a_task_with_no_references_is_not_listed(self):
        raw = dag(task("load", has_on_failure_callback=True), task("save", callback_defs=None))

        assert list(iter_declared_callbacks(raw)) == []

    def test_a_type_without_references_needs_no_flag(self):
        raw = dag(task("load", callback_defs={"on_failure_callback": []}))

        [declared] = iter_declared_callbacks(raw)

        assert declared.callbacks == {"on_failure_callback": []}

    def test_the_queue_and_executor_of_a_reference_are_read(self):
        raw = dag(
            task(
                has_on_failure_callback=True,
                callback_defs={"on_failure_callback": [sync(executor="celery", queue="fast")]},
            )
        )

        [declared] = iter_declared_callbacks(raw)

        [callback] = declared.callbacks["on_failure_callback"]
        assert (callback.executor, callback.queue) == ("celery", "fast")

    @pytest.mark.parametrize(
        ("raw", "error"),
        [
            pytest.param(
                dag(callback_defs=["a"]),
                "Invalid callback_defs at /callback_defs: must be a map of callback types to lists",
                id="not a map",
            ),
            pytest.param(
                dag(has_on_retry_callback=True, callback_defs={"on_retry_callback": [sync()]}),
                "Invalid callback_defs at /callback_defs: 'on_retry_callback' is not a callback of Dag "
                "'daily_report'",
                id="a task type on the Dag",
            ),
            pytest.param(
                dag(task("load", callback_defs={"on_start_callback": []})),
                "Invalid callback_defs at /tasks/0/__var/callback_defs: 'on_start_callback' is not a "
                "callback of task 'load'",
                id="an unknown type",
            ),
            pytest.param(
                dag(task("load", callback_defs={"on_failure_callback": sync()})),
                "Invalid callback_defs at /tasks/0/__var/callback_defs/on_failure_callback: must be a list",
                id="not a list",
            ),
            pytest.param(
                dag(task("load", callback_defs={"on_failure_callback": [sync()]})),
                "Invalid callback_defs at /tasks/0/__var/callback_defs/on_failure_callback: task 'load' has "
                "references, so has_on_failure_callback must be true",
                id="no flag on a task",
            ),
            pytest.param(
                dag(
                    has_on_success_callback=False,
                    callback_defs={"on_success_callback": [sync()]},
                ),
                "Invalid callback_defs at /callback_defs/on_success_callback: Dag 'daily_report' has "
                "references, so has_on_success_callback must be true",
                id="a false flag on the Dag",
            ),
            pytest.param(
                dag(
                    has_on_failure_callback=True,
                    callback_defs={"on_failure_callback": ["a.b"]},
                ),
                'Invalid callback at /callback_defs/on_failure_callback/0: must be a map with the kind "python_sync"',
                id="not a map entry",
            ),
            pytest.param(
                dag(
                    has_on_failure_callback=True,
                    callback_defs={"on_failure_callback": [{**sync(), "kind": "sdk_function"}]},
                ),
                'Invalid callback at /callback_defs/on_failure_callback/0: must be a map with the kind "python_sync"',
                id="another kind",
            ),
            pytest.param(
                dag(
                    has_on_failure_callback=True,
                    callback_defs={"on_failure_callback": [{**sync(), "kind": "python_async"}]},
                ),
                "Invalid callback at /callback_defs/on_failure_callback/0: an async callback is only for a "
                "deadline alert",
                id="an async callback",
            ),
            pytest.param(
                dag(
                    has_on_failure_callback=True,
                    callback_defs={"on_failure_callback": [sync(path="  ")]},
                ),
                "Invalid callback at /callback_defs/on_failure_callback/0: path must be a non-empty string",
                id="a blank path",
            ),
            pytest.param(
                dag(
                    has_on_failure_callback=True,
                    callback_defs={"on_failure_callback": [sync(kwargs=["a"])]},
                ),
                "Invalid callback at /callback_defs/on_failure_callback/0: kwargs must be a map",
                id="kwargs that are not a map",
            ),
            pytest.param(
                dag(
                    has_on_failure_callback=True,
                    callback_defs={"on_failure_callback": [sync(executor=3)]},
                ),
                "Invalid callback at /callback_defs/on_failure_callback/0: executor must be a string",
                id="an executor that is not a string",
            ),
            pytest.param(
                dag(
                    has_on_failure_callback=True,
                    callback_defs={"on_failure_callback": [{**sync(), "retries": 2}]},
                ),
                "Invalid callback at /callback_defs/on_failure_callback/0: unexpected field 'retries'",
                id="an unknown field",
            ),
            pytest.param(
                dag(
                    task(
                        "load",
                        has_on_execute_callback=True,
                        callback_defs={"on_execute_callback": [sync(queue="q")]},
                    )
                ),
                "Invalid callback at /tasks/0/__var/callback_defs/on_execute_callback/0: on_execute_callback "
                "runs in the task, so it takes no queue or executor",
                id="a queue on the execute callback",
            ),
        ],
    )
    def test_a_form_an_sdk_does_not_write_is_refused_where_it_sits(self, raw, error):
        with pytest.raises(ValueError, match=f"^{re.escape(error)}$"):
            list(iter_declared_callbacks(raw))


class TestDeadlineAlerts:
    def test_a_dag_with_no_deadline_has_no_alerts(self):
        assert read_deadline_alerts({"deadline": None}) == []
        assert read_deadline_alerts({}) == []
        assert read_deadline_alerts({"deadline": []}) == []

    def test_an_alert_is_read_with_its_interval_as_a_duration(self):
        read = read_alert(interval=90.5)

        assert (read.location, read.name, read.interval) == (
            "/deadline/0",
            "sla",
            datetime.timedelta(seconds=90.5),
        )
        assert read.callback == DeadlineAlertCallback("reports.escalate")

    def test_the_name_of_an_alert_is_optional(self):
        [read] = read_deadline_alerts({"deadline": [{k: v for k, v in alert().items() if k != "name"}]})

        assert read.name is None

    @pytest.mark.parametrize(
        ("reference", "expected"),
        [
            pytest.param(
                {"kind": "dag_run_logical_date"}, Models.DagRunLogicalDateDeadline(), id="logical date"
            ),
            pytest.param({"kind": "dag_run_queued_at"}, Models.DagRunQueuedAtDeadline(), id="queued at"),
            pytest.param(
                {"kind": "fixed_datetime", "at": "2026-12-31T00:00:00+01:00"},
                Models.FixedDatetimeDeadline(
                    datetime.datetime(2026, 12, 31, tzinfo=datetime.timezone(datetime.timedelta(hours=1)))
                ),
                id="fixed datetime with an offset",
            ),
            pytest.param(
                {"kind": "fixed_datetime", "at": "2026-12-31T00:00:00Z"},
                Models.FixedDatetimeDeadline(datetime.datetime(2026, 12, 31, tzinfo=datetime.UTC)),
                id="fixed datetime in UTC",
            ),
            pytest.param(
                {"kind": "average_runtime", "max_runs": 5, "min_runs": 2},
                Models.AverageRuntimeDeadline(max_runs=5, min_runs=2),
                id="average runtime",
            ),
            pytest.param(
                {"kind": "average_runtime", "max_runs": 5, "min_runs": None},
                Models.AverageRuntimeDeadline(max_runs=5, min_runs=5),
                id="average runtime, minimum is the maximum",
            ),
            pytest.param(
                {"kind": "average_runtime", "max_runs": None, "min_runs": None},
                Models.AverageRuntimeDeadline(max_runs=10, min_runs=10),
                id="average runtime with the default limit",
            ),
            pytest.param(
                {"kind": "average_runtime"},
                Models.AverageRuntimeDeadline(max_runs=10, min_runs=10),
                id="average runtime without limits",
            ),
        ],
    )
    def test_a_built_in_reference_is_built_as_core_decodes_it(self, reference, expected):
        read = read_alert(reference=reference)

        assert read.reference == expected
        assert type(read.reference) is type(expected)

    def test_a_python_reference_is_left_to_the_sidecar(self):
        reference = {"kind": "python", "path": "my_plugin.deadlines.Landed", "kwargs": {"batch": "eu"}}

        read = read_alert(reference=reference)

        assert read.reference == PythonReference(
            location="/deadline/0/reference", path="my_plugin.deadlines.Landed", kwargs={"batch": "eu"}
        )

    def test_every_kind_of_callback_is_read(self):
        sdk = {
            "kind": "sdk_function",
            "path": "example.com/reports.Escalate",
            "queue": "ts",
            "executor": "celery",
        }
        sync_callback = {
            "kind": "python_sync",
            "path": SEND,
            "kwargs": {"a": 1},
            "executor": "celery",
            "queue": "q",
        }
        async_callback = {"kind": "python_async", "path": NOTIFY, "kwargs": {}, "queue": "triggerer"}

        assert read_alert(callback=sdk).callback == DeadlineAlertCallback(
            "example.com/reports.Escalate", queue="ts", executor="celery"
        )
        assert read_alert(callback=sync_callback).callback == PythonCallback(
            location="/deadline/0/callback",
            is_async=False,
            path=SEND,
            kwargs={"a": 1},
            executor="celery",
            queue="q",
        )
        assert read_alert(callback=async_callback).callback == PythonCallback(
            location="/deadline/0/callback",
            is_async=True,
            path=NOTIFY,
            kwargs={},
            executor=None,
            queue="triggerer",
        )

    def test_an_sdk_function_may_set_a_queue_without_an_executor(self):
        callback = {"kind": "sdk_function", "path": "reports.escalate", "queue": "ts"}

        assert read_alert(callback=callback).callback == DeadlineAlertCallback("reports.escalate", queue="ts")

    @pytest.mark.parametrize(
        ("fields", "error"),
        [
            pytest.param(
                {"interval": -1}, "Invalid deadline interval at /deadline/0/interval", id="negative"
            ),
            pytest.param({"interval": True}, "Invalid deadline interval at /deadline/0/interval", id="bool"),
            pytest.param(
                {"interval": "1h"}, "Invalid deadline interval at /deadline/0/interval", id="string"
            ),
            pytest.param(
                {"interval": float("inf")}, "Invalid deadline interval at /deadline/0/interval", id="infinite"
            ),
            pytest.param(
                {"interval": 1e300},
                "Invalid deadline interval at /deadline/0/interval: is too large",
                id="huge",
            ),
            pytest.param(
                {"name": 3}, "Invalid deadline alert at /deadline/0: name must be a string", id="name"
            ),
            pytest.param(
                {"retries": 1},
                "Invalid deadline alert at /deadline/0: unexpected field 'retries'",
                id="field",
            ),
            pytest.param(
                {"reference": {"kind": "weekly"}},
                "Invalid deadline reference at /deadline/0/reference: must be a map with a kind of",
                id="unknown reference kind",
            ),
            pytest.param(
                {"reference": "dag_run_queued_at"},
                "Invalid deadline reference at /deadline/0/reference: must be a map with a kind of",
                id="reference that is not a map",
            ),
            pytest.param(
                {"reference": {"kind": "dag_run_queued_at", "at": "x"}},
                "Invalid deadline reference at /deadline/0/reference: unexpected field 'at'",
                id="field of another kind",
            ),
            pytest.param(
                {"reference": {"kind": "fixed_datetime", "at": "2026-12-31T00:00:00"}},
                "Invalid deadline reference at /deadline/0/reference: at must be an ISO 8601 string with an "
                "offset, got '2026-12-31T00:00:00'",
                id="datetime without an offset",
            ),
            pytest.param(
                {"reference": {"kind": "fixed_datetime"}},
                "Invalid deadline reference at /deadline/0/reference: at must be an ISO 8601 string with an "
                "offset, got None",
                id="no datetime",
            ),
            pytest.param(
                {"reference": {"kind": "average_runtime", "max_runs": 0}},
                "Invalid deadline reference at /deadline/0/reference: max_runs must be a positive integer",
                id="no runs",
            ),
            pytest.param(
                {"reference": {"kind": "average_runtime", "min_runs": True}},
                "Invalid deadline reference at /deadline/0/reference: min_runs must be a positive integer",
                id="bool runs",
            ),
            pytest.param(
                {"reference": {"kind": "python", "path": ""}},
                "Invalid deadline reference at /deadline/0/reference: path must be a non-empty string",
                id="python reference without a path",
            ),
            pytest.param(
                {"callback": {"kind": "lambda"}},
                "Invalid callback at /deadline/0/callback: must be a map with a kind of sdk_function, "
                "python_sync or python_async",
                id="unknown callback kind",
            ),
            pytest.param(
                {"callback": {"kind": "sdk_function", "path": ""}},
                "Invalid callback at /deadline/0/callback: path must be a non-empty string",
                id="empty function name",
            ),
            pytest.param(
                {"callback": {"kind": "sdk_function", "path": "a.b", "executor": "celery"}},
                "Invalid callback at /deadline/0/callback: an SDK function with an executor needs a queue",
                id="executor without a queue",
            ),
            pytest.param(
                {"callback": {"kind": "sdk_function", "path": "a.b", "kwargs": {}}},
                "Invalid callback at /deadline/0/callback: unexpected field 'kwargs'",
                id="kwargs of an SDK function",
            ),
            pytest.param(
                {"callback": {"kind": "python_async", "path": "a.b", "executor": "celery"}},
                "Invalid callback at /deadline/0/callback: an async callback runs in the triggerer, so it "
                "takes no executor",
                id="executor of an async callback",
            ),
        ],
    )
    def test_a_form_an_sdk_does_not_write_is_refused_where_it_sits(self, fields, error):
        with pytest.raises(ValueError, match=f"^{re.escape(error)}"):
            read_alert(**fields)

    @pytest.mark.parametrize(
        "deadline", [pytest.param({"name": "sla"}, id="one alert"), pytest.param("x", id="a string")]
    )
    def test_a_deadline_that_is_not_a_list_is_refused(self, deadline):
        with pytest.raises(
            ValueError, match="Invalid deadline at /deadline: must be a list of deadline alerts"
        ):
            read_deadline_alerts({"deadline": deadline})

    def test_the_id_of_a_stored_alert_is_not_an_alert_an_sdk_writes(self):
        with pytest.raises(ValueError, match="Invalid deadline alert at /deadline/0: must be a map"):
            read_deadline_alerts({"deadline": ["3f2c7e5a-0000-4000-8000-000000000000"]})

    def test_the_alert_that_fails_is_named_by_its_position(self):
        with pytest.raises(ValueError, match="Invalid deadline interval at /deadline/1/interval"):
            read_deadline_alerts({"deadline": [alert(), alert(interval=-5)]})
