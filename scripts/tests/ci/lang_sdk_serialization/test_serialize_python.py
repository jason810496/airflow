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

import copy
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from ci.lang_sdk_serialization.compare import TEST_DAGS, compare, get_task_defaults
from ci.lang_sdk_serialization.serialize_python import build_dag, receive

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


def test_a_task_with_a_retry_policy_serializes_the_flag_and_the_others_write_false():
    tasks = get_tasks(serialize("conformance_retry_policy"))

    assert tasks["with_policy"]["has_retry_policy"] is True
    assert tasks["with_policy"]["retries"] == 2
    assert tasks["without_policy"]["has_retry_policy"] is False
    assert "retry_policy" not in tasks["with_policy"]


def test_assets_and_an_alias_serialize_in_a_condition_and_on_the_task():
    dag = serialize("conformance_assets")
    task = get_tasks(dag)["load"]

    condition = dag["timetable"]["__var"]["asset_condition"]
    assert condition["__type"] == "asset_any"
    assert [item["__type"] for item in condition["objects"]] == ["asset_alias", "asset_all"]
    assert [asset["name"] for asset in condition["objects"][1]["objects"]] == [
        "orders",
        "FILE:///tmp/Customers/",
    ]
    assert [item["__var"]["uri"] for item in task["inlets"]] == ["file:///tmp/Customers", "regions"]
    assert [item["__type"] for item in task["outlets"]] == ["asset", "asset_alias"]
    assert {(dep["source"], dep["target"]) for dep in dag["dag_dependencies"]} == {
        ("asset", "conformance_assets"),
        ("asset-alias", "conformance_assets"),
        ("conformance_assets", "asset"),
        ("conformance_assets", "asset-alias"),
    }


def test_a_watcher_serializes_the_trigger_built_from_its_class_and_arguments():
    dag = serialize("conformance_asset_watcher")

    asset = dag["timetable"]["__var"]["asset_condition"]
    assert asset["watchers"] == [
        {
            "name": "incoming_file",
            "trigger": {
                "classpath": "airflow.providers.standard.triggers.file.FileDeleteTrigger",
                "kwargs": {"filepath": "/tmp/incoming.csv", "poke_interval": 2.0},
            },
        }
    ]
    assert get_tasks(dag)["consume"]["inlets"][0]["__var"]["watchers"] == asset["watchers"]


def serialize_python_and_receive(
    tmp_path: Path, dag_id: str, change: Callable[[dict[str, Any]], None]
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return what Python serializes for a Dag, and what Airflow receives of it once *change* writes it as an SDK."""
    case = next(case for case in yaml.safe_load(TEST_DAGS.read_text())["dags"] if case["dag_id"] == dag_id)
    python = json.loads(json.dumps({dag_id: DagSerialization.to_dict(build_dag(case))}))
    sdk = copy.deepcopy(python)
    change(sdk[dag_id]["dag"])
    sdk_output, received_output = tmp_path / "sdk.json", tmp_path / "received.json"
    sdk_output.write_text(json.dumps(sdk))
    receive(sdk_output, received_output)
    return python, json.loads(received_output.read_text())


def write_assets_like_an_sdk(dag: dict[str, Any]) -> None:
    """What an SDK sends for conformance_assets: raw assets, the schedule as its class with arguments."""
    customers = {"uri": "FILE:///tmp/Customers/", "group": "asset", "extra": {}}
    orders = {
        "name": "orders",
        "uri": "file:///tmp/orders",
        "group": "sales",
        "extra": {"owner": "team", "tags": ["a", 1, None]},
    }
    dag["timetable"] = {
        "__type": "airflow.timetables.simple.AssetTriggeredTimetable",
        "__kwargs": {
            "assets": {
                "__type": "asset_any",
                "objects": [
                    {"__type": "asset_alias", "name": "daily_exports", "group": "sales"},
                    {
                        "__type": "asset_all",
                        "objects": [{"__type": "asset", **orders}, {"__type": "asset", **customers}],
                    },
                ],
            }
        },
    }
    task = get_tasks(dag)["load"]
    task["inlets"] = [
        {"__type": "asset", "__var": customers},
        {"__type": "asset", "__var": {"name": "regions", "group": "asset", "extra": {}}},
    ]
    task["outlets"] = [
        {"__type": "asset", "__var": orders},
        {"__type": "asset_alias", "__var": {"name": "daily_exports", "group": "sales"}},
    ]
    del dag["dag_dependencies"]


def test_receive_stores_the_assets_an_sdk_sends_as_python_does(tmp_path):
    python, received = serialize_python_and_receive(tmp_path, "conformance_assets", write_assets_like_an_sdk)

    assert compare(python, received, get_task_defaults()) == []
    assert received["conformance_assets"]["dag"]["dag_dependencies"]


def test_receive_builds_the_watcher_trigger_an_sdk_sends_as_a_reference(tmp_path):
    def write_like_an_sdk(dag: dict[str, Any]) -> None:
        watcher = {
            "name": "incoming_file",
            "trigger": {
                "classpath": "airflow.providers.standard.triggers.file.FileDeleteTrigger",
                "kwargs": {"filepath": "/tmp/incoming.csv", "poke_interval": 2},
            },
        }
        asset = {"uri": "file:///tmp/incoming.csv", "group": "asset", "extra": {}, "watchers": [watcher]}
        dag["timetable"] = {
            "__type": "airflow.timetables.simple.AssetTriggeredTimetable",
            "__kwargs": {"assets": {"__type": "asset", **asset}},
        }
        get_tasks(dag)["consume"]["inlets"] = [{"__type": "asset", "__var": asset}]
        del dag["dag_dependencies"]

    python, received = serialize_python_and_receive(tmp_path, "conformance_asset_watcher", write_like_an_sdk)

    assert compare(python, received, get_task_defaults()) == []


def test_receive_expands_the_preset_an_sdk_sends_as_a_string(tmp_path):
    def write_like_an_sdk(dag: dict[str, Any]) -> None:
        dag["timetable"] = "@daily"

    python, received = serialize_python_and_receive(tmp_path, "conformance_diamond", write_like_an_sdk)

    assert python["conformance_diamond"]["dag"]["timetable"]["__var"]["expression"] == "0 0 * * *"
    assert compare(python, received, get_task_defaults()) == []


def test_receive_names_the_dag_that_airflow_cannot_load(tmp_path, capsys):
    def write_like_an_sdk(dag: dict[str, Any]) -> None:
        dag["timetable"]["__var"]["asset_condition"]["objects"][1]["objects"][0]["uri"] = "s3:///no-bucket"

    with pytest.raises(Exception, match="must contain a bucket name"):
        serialize_python_and_receive(tmp_path, "conformance_assets", write_like_an_sdk)

    assert "Airflow cannot load Dag 'conformance_assets' as the SDK wrote it" in capsys.readouterr().err
