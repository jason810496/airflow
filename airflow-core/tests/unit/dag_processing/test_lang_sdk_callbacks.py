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
"""How the Lang SDK Dag processor gives the callbacks and deadline alerts of a Dag the stored form a Python Dag's have."""

from __future__ import annotations

import datetime
import selectors
import socket
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO
from unittest.mock import MagicMock, patch

import pendulum
import pytest
from sqlalchemy import select
from structlog.typing import FilteringBoundLogger

from airflow import plugins_manager
from airflow.dag_processing import lang_sdk_processor
from airflow.dag_processing.lang_sdk_processor import LangSDKDagFileProcessorProcess
from airflow.dag_processing.post_parse import PRE_VALIDATE_STEPS
from airflow.dag_processing.processor import DagFileParseRequest, DagFileParsingResult
from airflow.exceptions import UnknownExecutorException
from airflow.executors.executor_loader import ExecutorLoader
from airflow.models.deadline_alert import DeadlineAlert as DeadlineAlertModel
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, BaseOperator, DeadlineAlert, DeadlineReference
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.parse import ResolveParseRequests, resolve
from airflow.sdk.definitions.callback import AsyncCallback, SyncCallback
from airflow.sdk.definitions.deadline import BaseDeadlineReference
from airflow.sdk.execution_time.supervisor import PsutilTracker
from airflow.sdk.serde import serialize
from airflow.serialization.decoders import decode_deadline_alert
from airflow.serialization.encoders import encode_deadline_alert
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG

BUNDLE_NAME = "testing"
SMTP = "airflow.providers.smtp.notifications.smtp.SmtpNotifier"


def notify(context=None, channel=None): ...


async def notify_later(context=None): ...


NOTIFY = f"{__name__}.notify"
NOTIFY_LATER = f"{__name__}.notify_later"
GREETING = "hello"
GREETING_PATH = f"{__name__}.GREETING"


@dataclass
class UpstreamLanded(BaseDeadlineReference):
    """A custom reference that a plugin registers, with an argument to construct it."""

    batch: str = ""
    evaluation_timing = "DAGRUN_QUEUED"

    def serialize_reference(self) -> dict[str, Any]:
        return {"reference_type": self.reference_name, "batch": self.batch}

    @classmethod
    def deserialize_reference(cls, reference_data: dict[str, Any]) -> UpstreamLanded:
        return cls(batch=reference_data["batch"])


LANDED = f"{__name__}.UpstreamLanded"


class NotAReference:
    """A class that a plugin registers by mistake, which records that it was constructed."""

    constructed: list[dict[str, Any]] = []

    def __init__(self, **kwargs: Any):
        self.constructed.append(kwargs)


@pytest.fixture
def registered_reference():
    with patch.object(
        plugins_manager,
        "get_deadline_references_plugins",
        autospec=True,
        return_value={LANDED: UpstreamLanded},
    ):
        yield


@pytest.fixture(autouse=True)
def lookup_executor():
    """Make every executor these Dags name available, and let a test make one unknown."""
    with patch.object(ExecutorLoader, "lookup_executor_name_by_str", autospec=True) as mock:
        yield mock


class InProcessSidecar:
    """Stands in for ``SidecarClient``, and answers a call at once with the real handlers of the parse job."""

    instances: list[InProcessSidecar] = []

    def __init__(self, **kwargs: Any):
        self.calls: list[ResolveParseRequests] = []
        InProcessSidecar.instances.append(self)

    def call(self, call: ResolveParseRequests, finish: Callable[..., None]) -> None:
        self.calls.append(call)
        finish(resolve(call, SidecarContext()))

    def check_deadlines(self) -> None:
        pass

    def close(self) -> None:
        pass


def _parse(*dags: LazyDeserializedDAG) -> LangSDKDagFileProcessorProcess:
    InProcessSidecar.instances = []
    proc = LangSDKDagFileProcessorProcess(
        id=uuid.uuid4(),
        pid=1,
        process=MagicMock(spec=PsutilTracker),
        logger_filehandle=MagicMock(spec=BinaryIO),
        stdin=MagicMock(spec=socket.socket),
        process_log=MagicMock(spec=FilteringBoundLogger),
        selector=MagicMock(spec=selectors.BaseSelector),
        bundle_name=BUNDLE_NAME,
        dag_file_rel_path="dag.native",
        listeners={},
        parse_request=DagFileParseRequest(
            file="/b/dag.native", bundle_path=Path("/b"), bundle_name=BUNDLE_NAME
        ),
    )
    with patch.object(lang_sdk_processor, "SidecarClient", InProcessSidecar):
        proc._handle_request(
            DagFileParsingResult(fileloc="/b/dag.native", serialized_dags=list(dags)),
            MagicMock(spec=FilteringBoundLogger),
            1,
        )
        proc._poll_exchange()
    return proc


def _sdk_dag(dag_id: str = "daily_report", **dag_kwargs: Any) -> LazyDeserializedDAG:
    """Return what a Lang SDK sends: the serialized Dag of a Python Dag with one task and no dependencies."""
    with DAG(dag_id, schedule=None, **dag_kwargs) as dag:
        BaseOperator(task_id="load")
    data = DagSerialization.to_dict(dag)
    data["dag"]["dag_dependencies"] = []
    return LazyDeserializedDAG(data=data)


def _stored(proc: LangSDKDagFileProcessorProcess, dag_id: str = "daily_report") -> dict[str, Any]:
    assert proc.parsing_result is not None
    [dag] = [dag for dag in proc.parsing_result.serialized_dags if dag.dag_id == dag_id]
    return dag.data["dag"]


def _task(dag: LazyDeserializedDAG) -> dict[str, Any]:
    return dag.data["dag"]["tasks"][0]["__var"]


def ref(path: str = NOTIFY, **fields: Any) -> dict[str, Any]:
    return {"kind": "python_sync", "path": path, "kwargs": {}, "executor": None, "queue": None, **fields}


def _import_error(proc: LangSDKDagFileProcessorProcess) -> str:
    assert proc.parsing_result is not None
    assert proc.parsing_result.import_errors is not None
    return proc.parsing_result.import_errors["dag.native"]


class TestCallbackDefs:
    def test_the_references_of_a_dag_and_a_task_are_stored_as_a_python_dag_stores_them(self):
        dag = _sdk_dag()
        dag.data["dag"].update(
            has_on_success_callback=True,
            callback_defs={"on_success_callback": [ref(NOTIFY, kwargs={"channel": "#ops"})]},
        )
        _task(dag).update(
            has_on_failure_callback=True,
            callback_defs={"on_failure_callback": [ref(SMTP, kwargs={"to": "oncall@example.com"})]},
        )

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        stored = _stored(proc)
        assert stored["callback_defs"] == {
            "on_success_callback": [serialize(SyncCallback(NOTIFY, {"channel": "#ops"}))]
        }
        assert _task(proc.parsing_result.serialized_dags[0])["callback_defs"] == {
            "on_failure_callback": [serialize(SyncCallback(SMTP, {"to": "oncall@example.com"}))]
        }
        assert stored["callback_defs"]["on_success_callback"][0] == {
            "__classname__": "airflow.sdk.definitions.callback.SyncCallback",
            "__version__": 0,
            "__data__": {"path": NOTIFY, "kwargs": {"channel": "#ops"}, "executor": None},
        }

    def test_the_stored_dag_loads_with_its_references_in_the_order_they_run(self):
        dag = _sdk_dag()
        _task(dag).update(
            has_on_retry_callback=True,
            callback_defs={"on_retry_callback": [ref("a.first"), ref(NOTIFY), ref("c.third")]},
        )

        proc = _parse(dag)

        loaded = DagSerialization.validate_serialized_dag(proc.parsing_result.serialized_dags[0].data)
        entries = loaded.task_dict["load"].callback_defs["on_retry_callback"]
        assert [entry["__data__"]["path"] for entry in entries] == ["a.first", NOTIFY, "c.third"]

    def test_the_arguments_are_python_values_when_the_callback_is_built(self):
        dag = _sdk_dag()
        dag.data["dag"].update(
            has_on_failure_callback=True,
            callback_defs={
                "on_failure_callback": [
                    ref(
                        kwargs={
                            "when": {"__type": "datetime", "__var": 1767225600},
                            "wait": {"__type": "timedelta", "__var": 90},
                            "options": {"__type": "dict", "__var": {"retries": 2}},
                            "tags": ["a", "b"],
                        }
                    )
                ]
            },
        )

        proc = _parse(dag)

        expected = SyncCallback(
            NOTIFY,
            {
                "when": pendulum.datetime(2026, 1, 1, tz="UTC"),
                "wait": datetime.timedelta(seconds=90),
                "options": {"retries": 2},
                "tags": ["a", "b"],
            },
        )
        assert proc.parsing_result.import_errors is None
        assert _stored(proc)["callback_defs"] == {"on_failure_callback": [serialize(expected)]}

    def test_the_executor_and_queue_of_a_reference_are_stored_only_when_set(self):
        dag = _sdk_dag()
        _task(dag).update(
            has_on_failure_callback=True,
            callback_defs={
                "on_failure_callback": [
                    ref(NOTIFY, executor="celery", queue="fast"),
                    ref(NOTIFY, executor="celery"),
                ]
            },
        )

        proc = _parse(dag)

        [routed, plain] = _task(proc.parsing_result.serialized_dags[0])["callback_defs"][
            "on_failure_callback"
        ]
        assert routed["__data__"]["queue"] == "fast"
        assert plain["__data__"]["executor"] == "celery"
        assert "queue" not in plain["__data__"]

    def test_the_references_of_a_mapped_task_are_stored_in_its_partial_arguments(self):
        with DAG("mapped", schedule=None) as python_dag:
            BashOperator.partial(task_id="load", bash_command="true").expand(env=[{"a": "1"}, {"a": "2"}])
        data = DagSerialization.to_dict(python_dag)
        data["dag"]["dag_dependencies"] = []
        partial = data["dag"]["tasks"][0]["__var"]["partial_kwargs"]
        partial.update(
            has_on_failure_callback=True,
            callback_defs={"on_failure_callback": [ref(SMTP, kwargs={"to": "a"})]},
        )

        proc = _parse(LazyDeserializedDAG(data=data))

        assert proc.parsing_result.import_errors is None
        [request] = InProcessSidecar.instances[0].calls[0].requests
        assert request.location == "/tasks/0/__var/partial_kwargs/callback_defs/on_failure_callback/0"
        stored = _stored(proc, "mapped")["tasks"][0]["__var"]["partial_kwargs"]
        assert stored["callback_defs"] == {
            "on_failure_callback": [serialize(SyncCallback(SMTP, {"to": "a"}))]
        }

    def test_a_dag_with_no_references_asks_the_sidecar_for_nothing(self):
        dag = _sdk_dag()
        dag.data["dag"].update(has_on_success_callback=True, callback_defs={"on_success_callback": []})
        _task(dag).update(has_on_failure_callback=True)

        proc = _parse(dag)

        assert InProcessSidecar.instances == []
        assert proc.parsing_result.import_errors is None
        assert "callback_defs" not in _stored(proc)

    def test_the_same_reference_in_many_places_is_one_request(self):
        dag = _sdk_dag()
        dag.data["dag"].update(has_on_success_callback=True, callback_defs={"on_success_callback": [ref()]})
        _task(dag).update(has_on_success_callback=True, callback_defs={"on_success_callback": [ref()]})

        proc = _parse(dag)

        [call] = InProcessSidecar.instances[0].calls
        assert [r.type for r in call.requests] == ["BuildSyncCallbackRef"]
        assert proc.parsing_result.import_errors is None

    @pytest.mark.parametrize(
        ("entry", "error"),
        [
            pytest.param(
                ref(NOTIFY, kwargs={"context": 1}), "ValueError: context is a reserved kwarg", id="context"
            ),
            pytest.param(
                ref(NOTIFY, kwargs={"x": {"a": 1}}),
                "ValueError: x: a map must be wrapped as",
                id="a bare map",
            ),
            pytest.param(
                ref("not a dot path"), "ImportError: `not a dot path` doesn't look like", id="bad path"
            ),
            pytest.param(ref(GREETING_PATH), "AttributeError: Provided callback", id="not callable"),
        ],
    )
    def test_a_reference_that_cannot_be_built_is_an_import_error_for_its_dag_only(self, entry, error):
        bad = _sdk_dag("bad")
        bad.data["dag"].update(has_on_failure_callback=True, callback_defs={"on_failure_callback": [entry]})
        good = _sdk_dag("good")

        proc = _parse(bad, good)

        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["good"]
        assert _import_error(proc).startswith(
            f"SidecarRequestFailed: Invalid callback at /callback_defs/on_failure_callback/0: {error}"
        )

    def test_a_form_an_sdk_does_not_write_is_an_import_error_for_its_dag_only(self):
        bad = _sdk_dag("bad")
        _task(bad).update(callback_defs={"on_failure_callback": [ref()]})
        good = _sdk_dag("good")

        proc = _parse(bad, good)

        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["good"]
        assert _import_error(proc) == (
            "ValueError: Invalid callback_defs at /tasks/0/__var/callback_defs/on_failure_callback: "
            "task 'load' has references, so has_on_failure_callback must be true"
        )


def _raw_alert(**fields: Any) -> dict[str, Any]:
    return {
        "name": None,
        "reference": {"kind": "dag_run_logical_date"},
        "interval": 3600,
        "callback": {"kind": "python_sync", "path": NOTIFY, "kwargs": {}, "executor": None, "queue": None},
        **fields,
    }


def _python_alerts(*alerts: DeadlineAlert) -> list[dict[str, Any]]:
    """Return the alerts as the stored form of a Python Dag with them."""
    with DAG("expected", schedule=None, deadline=list(alerts)) as dag:
        BaseOperator(task_id="load")
    return DagSerialization.to_dict(dag)["dag"]["deadline"]


class TestDeadlineAlerts:
    @pytest.mark.parametrize(
        ("raw", "python"),
        [
            pytest.param(
                {"kind": "dag_run_logical_date"}, DeadlineReference.DAGRUN_LOGICAL_DATE, id="logical date"
            ),
            pytest.param({"kind": "dag_run_queued_at"}, DeadlineReference.DAGRUN_QUEUED_AT, id="queued at"),
            pytest.param(
                {"kind": "fixed_datetime", "at": "2026-12-31T00:00:00+01:00"},
                DeadlineReference.FIXED_DATETIME(
                    datetime.datetime(2026, 12, 31, tzinfo=datetime.timezone(datetime.timedelta(hours=1)))
                ),
                id="fixed datetime",
            ),
            pytest.param(
                {"kind": "average_runtime", "max_runs": 5, "min_runs": 2},
                DeadlineReference.AVERAGE_RUNTIME(max_runs=5, min_runs=2),
                id="average runtime",
            ),
            pytest.param(
                {"kind": "average_runtime", "max_runs": None, "min_runs": None},
                DeadlineReference.AVERAGE_RUNTIME(),
                id="average runtime with the defaults",
            ),
        ],
    )
    def test_a_built_in_reference_is_stored_as_a_python_dag_stores_it(self, raw, python):
        callback = SyncCallback(NOTIFY, {"channel": "#ops"}, executor="celery")
        expected = _python_alerts(
            DeadlineAlert(python, datetime.timedelta(seconds=90.5), callback, name="sla")
        )
        dag = _sdk_dag()
        dag.data["dag"]["deadline"] = [
            _raw_alert(
                name="sla",
                reference=raw,
                interval=90.5,
                callback=ref(NOTIFY, kwargs={"channel": "#ops"}, executor="celery"),
            )
        ]

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert _stored(proc)["deadline"] == expected

    def test_an_async_callback_is_stored_as_a_python_dag_stores_it(self):
        expected = _python_alerts(
            DeadlineAlert(
                DeadlineReference.DAGRUN_QUEUED_AT,
                datetime.timedelta(hours=2),
                AsyncCallback(NOTIFY_LATER, {"channel": "#ops"}, queue="triggerer"),
            )
        )
        dag = _sdk_dag()
        dag.data["dag"]["deadline"] = [
            _raw_alert(
                reference={"kind": "dag_run_queued_at"},
                interval=7200,
                callback={
                    "kind": "python_async",
                    "path": NOTIFY_LATER,
                    "kwargs": {"channel": "#ops"},
                    "queue": "triggerer",
                },
            )
        ]

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert _stored(proc)["deadline"] == expected

    def test_a_sync_callback_with_a_queue_stores_it(self):
        expected = _python_alerts(
            DeadlineAlert(
                DeadlineReference.DAGRUN_LOGICAL_DATE,
                datetime.timedelta(hours=1),
                SyncCallback(NOTIFY, executor="celery", queue="fast"),
            )
        )
        dag = _sdk_dag()
        dag.data["dag"]["deadline"] = [_raw_alert(callback=ref(NOTIFY, executor="celery", queue="fast"))]

        proc = _parse(dag)

        assert _stored(proc)["deadline"] == expected
        assert expected[0]["callback"]["__data__"]["queue"] == "fast"

    @pytest.mark.usefixtures("registered_reference")
    def test_a_custom_reference_is_stored_as_a_python_dag_stores_it(self):
        expected = _python_alerts(
            DeadlineAlert(UpstreamLanded("eu"), datetime.timedelta(minutes=30), SyncCallback(NOTIFY))
        )
        dag = _sdk_dag()
        dag.data["dag"]["deadline"] = [
            _raw_alert(
                reference={"kind": "python", "path": LANDED, "kwargs": {"batch": "eu"}},
                interval=1800,
                callback=ref(NOTIFY),
            )
        ]

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert _stored(proc)["deadline"] == expected
        assert expected[0]["reference"] == {
            "reference_type": "UpstreamLanded",
            "batch": "eu",
            "evaluation_timing": "DAGRUN_QUEUED",
            "__class_path": LANDED,
        }

    def test_a_reference_no_plugin_registers_is_an_import_error_for_its_dag_only(self):
        bad = _sdk_dag("bad")
        bad.data["dag"]["deadline"] = [_raw_alert(reference={"kind": "python", "path": LANDED, "kwargs": {}})]
        good = _sdk_dag("good")

        with patch.object(plugins_manager, "get_deadline_references_plugins", autospec=True, return_value={}):
            proc = _parse(bad, good)

        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["good"]
        assert _import_error(proc).startswith(
            "SidecarRequestFailed: Invalid deadline reference at /deadline/0/reference: "
            f"DeadlineReferenceNotRegistered: Custom deadline reference class '{LANDED}' is not registered"
        )

    def test_a_class_that_is_not_a_deadline_reference_is_refused_before_it_is_constructed(self):
        dag = _sdk_dag()
        dag.data["dag"]["deadline"] = [_raw_alert(reference={"kind": "python", "path": LANDED, "kwargs": {}})]

        with patch.object(
            plugins_manager,
            "get_deadline_references_plugins",
            autospec=True,
            return_value={LANDED: NotAReference},
        ):
            proc = _parse(dag)

        assert NotAReference.constructed == []
        assert f"TypeError: {LANDED} is not a deadline reference" in _import_error(proc)

    def test_an_sdk_function_is_stored_by_its_name_with_the_queue_and_executor_it_sets(self):
        dag = _sdk_dag()
        dag.data["dag"]["deadline"] = [
            _raw_alert(
                name="sla",
                callback={
                    "kind": "sdk_function",
                    "path": "example.com/reports.Escalate",
                    "queue": "typescript",
                    "executor": None,
                },
            ),
            _raw_alert(
                callback={"kind": "sdk_function", "path": "reports.page", "queue": "go", "executor": "celery"}
            ),
            _raw_alert(callback={"kind": "sdk_function", "path": "reports.plain"}),
        ]

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert InProcessSidecar.instances == []
        callbacks = [alert["callback"] for alert in _stored(proc)["deadline"]]
        assert callbacks == [
            {
                "__classname__": "airflow.sdk.definitions.callback.DeadlineAlertCallback",
                "__version__": 0,
                "__data__": data,
            }
            for data in (
                {"path": "example.com/reports.Escalate", "queue": "typescript"},
                {"path": "reports.page", "queue": "go", "executor": "celery"},
                {"path": "reports.plain"},
            )
        ]

    def test_a_stored_sdk_function_decodes_and_encodes_again_as_it_is(self):
        dag = _sdk_dag()
        dag.data["dag"]["deadline"] = [
            _raw_alert(
                callback={"kind": "sdk_function", "path": "example.com/reports.Escalate", "queue": "ts"}
            )
        ]
        [alert] = _stored(_parse(dag))["deadline"]

        decoded = decode_deadline_alert(alert)

        assert decoded.callback.path == "example.com/reports.Escalate"
        assert (decoded.callback.queue, decoded.callback.executor) == ("ts", None)
        assert encode_deadline_alert(decoded) == alert

    def test_the_stored_alerts_load_with_the_dag(self):
        dag = _sdk_dag()
        dag.data["dag"]["deadline"] = [
            _raw_alert(callback={"kind": "sdk_function", "path": "reports.escalate", "queue": "ts"}),
            _raw_alert(reference={"kind": "dag_run_queued_at"}, callback=ref()),
        ]

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        loaded = DagSerialization.validate_serialized_dag(proc.parsing_result.serialized_dags[0].data)
        assert loaded.deadline is not None
        assert len(loaded.deadline) == 2

    def test_a_dag_without_alerts_keeps_a_null_deadline(self):
        proc = _parse(_sdk_dag())

        assert _stored(proc)["deadline"] is None
        assert InProcessSidecar.instances == []

    @pytest.mark.parametrize(
        ("fields", "error"),
        [
            pytest.param(
                {"interval": -1}, "Invalid deadline interval at /deadline/0/interval", id="interval"
            ),
            pytest.param(
                {"reference": {"kind": "fixed_datetime", "at": "2026-12-31T00:00:00"}},
                "Invalid deadline reference at /deadline/0/reference",
                id="a datetime without an offset",
            ),
            pytest.param(
                {"callback": {"kind": "python_async", "path": NOTIFY_LATER, "executor": "celery"}},
                "Invalid callback at /deadline/0/callback: an async callback runs in the triggerer",
                id="an executor on an async callback",
            ),
            pytest.param(
                {"callback": {"kind": "sdk_function", "path": "reports.page", "executor": "celery"}},
                "Invalid callback at /deadline/0/callback: an SDK function with an executor needs a queue",
                id="an SDK function with an executor and no queue",
            ),
        ],
    )
    def test_a_form_an_sdk_does_not_write_is_an_import_error_for_its_dag_only(self, fields, error):
        bad = _sdk_dag("bad")
        bad.data["dag"]["deadline"] = [_raw_alert(**fields)]
        good = _sdk_dag("good")

        proc = _parse(bad, good)

        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["good"]
        assert _import_error(proc).startswith(f"ValueError: {error}")

    def test_an_async_callback_that_is_not_awaitable_is_an_import_error(self):
        dag = _sdk_dag()
        dag.data["dag"]["deadline"] = [
            _raw_alert(callback={"kind": "python_async", "path": NOTIFY, "kwargs": {}, "queue": None})
        ]

        proc = _parse(dag)

        assert "AttributeError: Provided callback" in _import_error(proc)
        assert "is not awaitable" in _import_error(proc)


def _reject_the_unknown_executor(executor_name: str, **_: Any) -> None:
    if executor_name == "no.such.Executor":
        raise UnknownExecutorException(executor_name)


class TestCallbackExecutors:
    @pytest.mark.parametrize(
        ("dag_keys", "owner"),
        [
            pytest.param(
                {"callback_executor": "no.such.Executor"},
                "The callback_executor of Dag 'bad'",
                id="callback_executor",
            ),
            pytest.param(
                {
                    "has_on_failure_callback": True,
                    "callback_defs": {"on_failure_callback": [ref(NOTIFY, executor="no.such.Executor")]},
                },
                "The on_failure_callback of Dag 'bad'",
                id="a reference of a Dag callback",
            ),
            pytest.param(
                {"deadline": [_raw_alert(callback=ref(NOTIFY, executor="no.such.Executor"))]},
                "A deadline callback of Dag 'bad'",
                id="a deadline callback",
            ),
        ],
    )
    def test_an_unknown_executor_is_an_import_error_for_its_dag_only(self, lookup_executor, dag_keys, owner):
        lookup_executor.side_effect = _reject_the_unknown_executor
        bad = _sdk_dag("bad")
        bad.data["dag"].update(dag_keys)
        good = _sdk_dag("good")

        proc = _parse(bad, good)

        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["good"]
        assert _import_error(proc).startswith(
            f"UnknownExecutorException: {owner} specifies executor 'no.such.Executor', which is not available."
        )


class TestStoredSteps:
    def test_the_steps_run_after_the_timetable_is_built(self):
        names = [type(step).__name__ for step in PRE_VALIDATE_STEPS]

        assert names[-3:] == ["BuildTimetables", "BuildCallbackDefs", "BuildDeadlineAlerts"]

    @pytest.mark.db_test
    @pytest.mark.usefixtures("testing_dag_bundle", "registered_reference")
    def test_the_alert_rows_are_the_ones_a_python_dag_gets(self, session):
        from airflow.dag_processing.collection import update_dag_parsing_results_in_db

        alerts = (
            DeadlineAlert(
                DeadlineReference.DAGRUN_QUEUED_AT,
                datetime.timedelta(hours=1),
                SyncCallback(NOTIFY, executor="x"),
            ),
            DeadlineAlert(UpstreamLanded("eu"), datetime.timedelta(minutes=30), AsyncCallback(NOTIFY_LATER)),
        )
        expected = _python_alerts(*alerts)
        dag = _sdk_dag("with_alerts")
        dag.data["dag"]["deadline"] = [
            _raw_alert(
                reference={"kind": "dag_run_queued_at"}, interval=3600, callback=ref(NOTIFY, executor="x")
            ),
            _raw_alert(
                reference={"kind": "python", "path": LANDED, "kwargs": {"batch": "eu"}},
                interval=1800,
                callback={"kind": "python_async", "path": NOTIFY_LATER, "kwargs": {}, "queue": None},
            ),
        ]
        proc = _parse(dag)

        import_errors: dict[str, str] = {}
        update_dag_parsing_results_in_db(
            bundle_name="testing",
            bundle_version=None,
            dags=proc.parsing_result.serialized_dags,
            import_errors=import_errors,
            parse_duration=None,
            warnings=set(),
            session=session,
        )

        rows = {row.reference["reference_type"]: row for row in session.scalars(select(DeadlineAlertModel))}
        assert import_errors == {}
        assert sorted(rows) == ["DagRunQueuedAtDeadline", "UpstreamLanded"]
        for alert, row in zip(expected, (rows["DagRunQueuedAtDeadline"], rows["UpstreamLanded"])):
            assert (row.reference, row.interval, row.callback_def) == (
                alert["reference"],
                alert["interval"],
                alert["callback"],
            )
