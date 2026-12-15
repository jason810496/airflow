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
from __future__ import annotations

from typing import Any

import yaml
from ci.lang_sdk_serialization.compare import TEST_DAGS
from ci.lang_sdk_serialization.serialize_python import build_dag

from airflow.serialization.serialized_objects import DagSerialization


def serialize(dag_id: str) -> dict[str, Any]:
    case = next(case for case in yaml.safe_load(TEST_DAGS.read_text())["dags"] if case["dag_id"] == dag_id)
    return DagSerialization.to_dict(build_dag(case))["dag"]


def get_tasks(dag: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {task["__var"]["task_id"]: task["__var"] for task in dag["tasks"]}


def get_group(dag: dict[str, Any], group_id: str) -> dict[str, Any]:
    group = dag["task_group"]
    parts = group_id.split(".")
    for end in range(1, len(parts) + 1):
        group = group["children"][".".join(parts[:end])][1]
    return group


def test_a_setup_and_a_teardown_serialize_with_their_roles():
    tasks = get_tasks(serialize("conformance_setup_teardown"))

    assert tasks["create"]["is_setup"] is True
    assert "is_teardown" not in tasks["create"]
    assert "is_setup" not in tasks["delete"]
    assert tasks["delete"]["is_teardown"] is True
    assert tasks["delete"]["trigger_rule"] == "all_done_setup_success"
    assert tasks["delete"]["on_failure_fail_dagrun"] is True
    assert tasks["create"]["downstream_task_ids"] == ["delete", "work"]
    assert tasks["work"]["downstream_task_ids"] == ["delete"]
    assert not {"is_setup", "is_teardown", "on_failure_fail_dagrun"} & tasks["work"].keys()
    assert "trigger_rule" not in tasks["work"]


def test_a_teardown_that_does_not_fail_the_dag_run_leaves_on_failure_fail_dagrun_out():
    tasks = get_tasks(serialize("conformance_setup_teardown_plain"))

    assert tasks["delete"]["is_teardown"] is True
    assert tasks["delete"]["trigger_rule"] == "all_done_setup_success"
    assert "on_failure_fail_dagrun" not in tasks["delete"]


def test_a_group_ending_in_a_teardown_leaves_from_the_task_before_it():
    dag = serialize("conformance_setup_teardown_group")
    tasks = get_tasks(dag)

    assert tasks["job.create"]["is_setup"] is True
    assert tasks["job.delete"]["is_teardown"] is True
    assert tasks["job.delete"]["on_failure_fail_dagrun"] is True
    assert tasks["job.work"]["downstream_task_ids"] == ["job.delete", "report"]
    assert "downstream_task_ids" not in tasks["job.delete"]
    assert get_group(dag, "job")["downstream_task_ids"] == ["report"]


def test_a_nested_group_ending_in_a_teardown_leaves_from_the_task_before_it():
    dag = serialize("conformance_setup_teardown_nested_group")
    tasks = get_tasks(dag)

    assert tasks["outer.create_a"]["is_setup"] is True
    assert tasks["outer.create_b"]["is_setup"] is True
    assert tasks["outer.inner.cleanup"]["is_teardown"] is True
    assert tasks["outer.inner.run"]["downstream_task_ids"] == ["outer.inner.cleanup", "report"]
    assert "downstream_task_ids" not in tasks["outer.inner.cleanup"]
    assert tasks["seed"]["downstream_task_ids"] == ["outer.create_a", "outer.create_b"]
    outer = get_group(dag, "outer")
    assert outer["upstream_task_ids"] == ["seed"]
    assert outer["downstream_task_ids"] == ["report"]


def test_a_group_ending_in_two_chained_teardowns_leaves_from_the_tasks_before_them():
    dag = serialize("conformance_two_teardowns")
    tasks = get_tasks(dag)

    assert tasks["job.create"]["is_setup"] is True
    for teardown in ("job.delete_a", "job.delete_b"):
        assert tasks[teardown]["is_teardown"] is True
        assert tasks[teardown]["trigger_rule"] == "all_done_setup_success"
        assert "report" not in tasks[teardown].get("downstream_task_ids", [])
    assert tasks["job.delete_a"]["downstream_task_ids"] == ["job.delete_b"]
    assert tasks["job.extract"]["downstream_task_ids"] == ["job.delete_a", "report"]
    assert tasks["job.load"]["downstream_task_ids"] == ["job.delete_b", "report"]
    assert get_group(dag, "job")["downstream_task_ids"] == ["report"]
