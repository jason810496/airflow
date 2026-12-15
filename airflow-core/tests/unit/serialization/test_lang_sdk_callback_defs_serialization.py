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
"""The Python references of the callbacks of a Lang SDK Dag are stored in the Dag and in its tasks."""

from __future__ import annotations

import copy
from datetime import timedelta
from typing import Any

import pytest
from jsonschema import Draft7Validator, ValidationError

from airflow.exceptions import DeserializationError
from airflow.models.serialized_dag import SerializedDagModel
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, BaseOperator, DeadlineAlert, DeadlineReference
from airflow.sdk.definitions.callback import SyncCallback
from airflow.serialization.encoders import encode_deadline_alert
from airflow.serialization.json_schema import load_dag_schema_dict
from airflow.serialization.serialized_objects import DagSerialization

NOTIFY = "my_plugin.alerts.notify"
SMTP = "airflow.providers.smtp.notifications.smtp.SmtpNotifier"


def _entry(path: Any = NOTIFY, kwargs: Any = None, **fields: Any) -> dict[str, Any]:
    """Build a stored ``SyncCallback`` as ``encode_deadline_alert`` writes it, with the given extra fields."""
    return {
        "__classname__": "airflow.sdk.definitions.callback.SyncCallback",
        "__version__": 0,
        "__data__": {"path": path, "kwargs": kwargs or {}, "executor": None, **fields},
    }


def _payload(*, mapped: bool = False) -> dict[str, Any]:
    """Build the payload of a Lang SDK Dag from a Python Dag, so each test adds the keys it is about."""
    with DAG("lang_sdk_callbacks", schedule=None) as dag:
        if mapped:
            BashOperator.partial(task_id="load", bash_command="true").expand(env=[{"a": "1"}, {"a": "2"}])
        else:
            BaseOperator(task_id="load")
    return DagSerialization.to_dict(dag)


OPERATOR = {
    "task_id": "load",
    "task_type": "BaseOperator",
    "_task_module": "airflow.sdk",
    "ui_color": "#fff",
    "ui_fgcolor": "#000",
    "template_fields": [],
}


def _validate_task(**keys: Any) -> None:
    """Validate a task against the operator definition, which a whole Dag's schema check leaves out."""
    schema = {"definitions": load_dag_schema_dict()["definitions"], "$ref": "#/definitions/operator"}
    Draft7Validator(schema).validate({**OPERATOR, **keys})


def _task(data: dict[str, Any]) -> dict[str, Any]:
    (task,) = data["dag"]["tasks"]
    return task["__var"]


def _load(data: dict[str, Any]):
    DagSerialization.validate_serialized_dag(data)
    return DagSerialization.from_dict(copy.deepcopy(data))


def test_dag_and_task_callback_defs_reach_the_deserialized_dag():
    data = _payload()
    data["dag"].update(
        has_on_success_callback=True,
        callback_defs={"on_success_callback": [_entry(kwargs={"channel": "#ops"})]},
    )
    _task(data).update(
        has_on_failure_callback=True,
        callback_defs={"on_failure_callback": [_entry(SMTP, kwargs={"to": "oncall@example.com"})]},
    )

    dag = _load(data)

    assert dag.callback_defs == {"on_success_callback": [_entry(kwargs={"channel": "#ops"})]}
    assert dag.task_dict["load"].callback_defs == {
        "on_failure_callback": [_entry(SMTP, kwargs={"to": "oncall@example.com"})]
    }


def test_callbacks_of_one_type_keep_their_run_order():
    data = _payload()
    _task(data)["callback_defs"] = {
        "on_failure_callback": [_entry("a.first"), _entry("b.second"), _entry("c.third")]
    }

    paths = [
        e["__data__"]["path"] for e in _load(data).task_dict["load"].callback_defs["on_failure_callback"]
    ]

    assert paths == ["a.first", "b.second", "c.third"]


def test_every_task_callback_type_is_accepted():
    data = _payload()
    types = ("execute", "success", "failure", "retry", "skipped")
    _task(data)["callback_defs"] = {f"on_{kind}_callback": [_entry()] for kind in types}

    assert set(_load(data).task_dict["load"].callback_defs) == {f"on_{kind}_callback" for kind in types}


def test_callback_queue_and_executor_reach_the_deserialized_dag():
    data = _payload()
    data["dag"].update(callback_queue="typescript", callback_executor="celery")

    dag = _load(data)

    assert dag.callback_queue == "typescript"
    assert dag.callback_executor == "celery"


def test_callback_queue_and_executor_may_be_null():
    data = _payload()
    data["dag"].update(callback_queue=None, callback_executor=None)

    dag = _load(data)

    assert dag.callback_queue is None
    assert dag.callback_executor is None


def test_a_reference_keeps_its_own_queue_and_executor():
    data = _payload()
    _task(data)["callback_defs"] = {"on_retry_callback": [_entry(executor="remote", queue="slow")]}

    (entry,) = _load(data).task_dict["load"].callback_defs["on_retry_callback"]

    assert entry["__data__"]["queue"] == "slow"
    assert entry["__data__"]["executor"] == "remote"


def test_python_writes_no_callback_fields():
    data = _payload()

    assert not {"callback_defs", "callback_queue", "callback_executor"} & data["dag"].keys()
    assert "callback_defs" not in _task(data)
    dag = _load(data)
    assert dag.callback_defs is None
    assert dag.callback_queue is None
    assert dag.callback_executor is None
    assert dag.task_dict["load"].callback_defs is None


def test_a_stored_sync_callback_is_what_the_python_encoder_writes():
    """The schema describes the form a deadline alert stores, so one decoder reads both."""
    alert = DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=SyncCallback(NOTIFY, kwargs={"channel": "#ops"}, executor="remote", queue="slow"),
    )
    stored = encode_deadline_alert(alert)["callback"]
    data = _payload()
    _task(data)["callback_defs"] = {"on_failure_callback": [stored]}

    (entry,) = _load(data).task_dict["load"].callback_defs["on_failure_callback"]

    assert entry == stored
    assert entry["__data__"]["queue"] == "slow"


@pytest.mark.parametrize(
    "dag_keys",
    [
        pytest.param({"callback_defs": {"on_retry_callback": [_entry()]}}, id="dag-type-without-a-callback"),
        pytest.param({"callback_defs": {"on_success_callback": _entry()}}, id="list-is-an-entry"),
        pytest.param({"callback_defs": [_entry()]}, id="defs-is-a-list"),
        pytest.param({"callback_defs": {"on_success_callback": [{"path": NOTIFY}]}}, id="entry-not-encoded"),
        pytest.param({"callback_queue": 7}, id="queue-not-a-string"),
        pytest.param({"callback_executor": ["celery"]}, id="executor-not-a-string"),
    ],
)
def test_dag_schema_rejects_a_malformed_callback_field(dag_keys):
    data = _payload()
    data["dag"].update(dag_keys)

    with pytest.raises(DeserializationError, match="does not match the schema"):
        DagSerialization.validate_serialized_dag(data)


@pytest.mark.parametrize(
    "defs",
    [
        pytest.param({"on_unknown_callback": [_entry()]}, id="unknown-type"),
        pytest.param({"on_failure_callback": [_entry(path=7)]}, id="path-not-a-string"),
        pytest.param({"on_failure_callback": [{**_entry(), "__classname__": "builtins.object"}]}, id="class"),
        pytest.param({"on_failure_callback": [_entry(timeout=3)]}, id="extra-field"),
        pytest.param({"on_failure_callback": [_entry(queue=3)]}, id="queue-not-a-string"),
        pytest.param({"on_failure_callback": [_entry(kwargs=["a"])]}, id="kwargs-not-an-object"),
        pytest.param({"on_failure_callback": ["a.b"]}, id="entry-is-a-string"),
        pytest.param({"on_failure_callback": _entry()}, id="list-is-an-entry"),
    ],
)
def test_task_schema_rejects_a_malformed_callback_def(defs):
    _validate_task()  # The task is valid without the field, so the cases below fail on their own account.

    with pytest.raises(ValidationError):
        _validate_task(callback_defs=defs)


def test_task_schema_rejects_an_entry_without_a_path():
    entry = _entry()
    del entry["__data__"]["path"]

    with pytest.raises(ValidationError, match="'path' is a required property"):
        _validate_task(callback_defs={"on_failure_callback": [entry]})


def test_task_schema_accepts_every_callback_type():
    _validate_task(
        callback_defs={
            f"on_{kind}_callback": [_entry(queue="slow")]
            for kind in ("execute", "success", "failure", "retry", "skipped")
        }
    )


@pytest.mark.parametrize("location", ["partial_kwargs", "task"])
def test_a_mapped_task_reads_its_callback_defs_from_partial_kwargs(location):
    data = _payload(mapped=True)
    defs = {"on_failure_callback": [_entry()]}
    if location == "partial_kwargs":
        _task(data)["partial_kwargs"]["callback_defs"] = defs
    else:
        _task(data)["callback_defs"] = defs

    mapped = _load(data).task_dict["load"]

    assert mapped.is_mapped
    assert mapped.callback_defs == defs


def test_a_mapped_task_without_callback_defs_has_none():
    assert _load(_payload(mapped=True)).task_dict["load"].callback_defs is None


@pytest.mark.parametrize(
    "change",
    [
        pytest.param(lambda entry: entry["__data__"].update(path="my_plugin.alerts.other"), id="path"),
        pytest.param(lambda entry: entry["__data__"]["kwargs"].update(channel="#dev"), id="kwargs"),
        pytest.param(lambda entry: entry["__data__"].update(queue="slow"), id="queue"),
    ],
)
def test_a_changed_reference_changes_the_dag_hash(change):
    def build(mutate=None) -> str:
        data = _payload()
        entry = _entry(kwargs={"channel": "#ops"})
        if mutate:
            mutate(entry)
        data["dag"]["callback_defs"] = {"on_success_callback": [entry]}
        return SerializedDagModel.hash(data)

    assert build() == build()
    assert build(change) != build()


def test_the_run_order_of_references_is_part_of_the_dag_hash():
    def build(paths: list[str]) -> str:
        data = _payload()
        _task(data)["callback_defs"] = {"on_failure_callback": [_entry(path) for path in paths]}
        return SerializedDagModel.hash(data)

    assert build(["a.first", "b.second"]) != build(["b.second", "a.first"])
