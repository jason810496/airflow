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
"""A sensor of a Lang SDK Dag is read from the same keys Python writes for a sensor."""

from __future__ import annotations

import pytest

from airflow.sdk import DAG, BaseOperator
from airflow.serialization.serialized_objects import DagSerialization
from airflow.ti_deps.deps.ready_to_reschedule import ReadyToRescheduleDep

SENSOR_KEYS = {
    "_is_sensor": True,
    "reschedule": True,
    "mode": "reschedule",
    "poke_interval": 5.0,
    "timeout": 300.0,
    "exponential_backoff": True,
    "max_wait": 8.0,
    "soft_fail": False,
    "never_fail": False,
    "silent_fail": False,
    "is_stub": True,
}


def _payload(**task_keys) -> dict:
    """Build the payload a Lang SDK runtime sends, with its sensor keys added to the task."""
    with DAG("lang_sdk_sensor", schedule=None) as dag:
        BaseOperator(task_id="wait")
    data = DagSerialization.to_dict(dag)
    (task,) = data["dag"]["tasks"]
    task["__var"].update(task_keys)
    return data


def _load_task(data: dict):
    DagSerialization.validate_serialized_dag(data)
    return DagSerialization.from_dict(data).task_dict["wait"]


def test_sensor_payload_gets_the_reschedule_dependency():
    task = _load_task(_payload(**SENSOR_KEYS))

    assert any(isinstance(dep, ReadyToRescheduleDep) for dep in task.deps)
    assert task.is_stub
    assert task.reschedule is True
    assert task.mode == "reschedule"
    assert task.poke_interval == 5.0
    assert task.timeout == 300.0


def test_poke_mode_sensor_still_gets_the_reschedule_dependency():
    """The scheduler holds a sensor that reschedules itself no matter how its mode is declared."""
    task = _load_task(_payload(**{**SENSOR_KEYS, "reschedule": False, "mode": "poke"}))

    assert any(isinstance(dep, ReadyToRescheduleDep) for dep in task.deps)
    assert task.reschedule is False
    assert task.mode == "poke"


@pytest.mark.parametrize("task_keys", [{"is_stub": True}, {"is_stub": True, "reschedule": False}])
def test_task_without_the_sensor_flag_has_no_reschedule_dependency(task_keys):
    task = _load_task(_payload(**task_keys))

    assert task.is_stub
    assert not any(isinstance(dep, ReadyToRescheduleDep) for dep in task.deps)
