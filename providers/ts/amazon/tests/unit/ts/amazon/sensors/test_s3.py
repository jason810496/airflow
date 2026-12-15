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

from airflow.providers.ts.amazon.sensors.s3 import S3KeySensor
from airflow.sdk import DAG, LangSdkProviderOperator
from airflow.serialization.serialized_objects import DagSerialization


def serialize(dag: DAG) -> dict:
    data = DagSerialization.to_dict(dag)
    DagSerialization.validate_serialized_dag(data)
    return {entry["__var"]["task_id"]: entry["__var"] for entry in data["dag"]["tasks"]}


def test_sensor_is_implemented_in_a_lang_sdk():
    assert issubclass(S3KeySensor, LangSdkProviderOperator)
    assert S3KeySensor.is_stub is True
    assert S3KeySensor.template_fields == ("aws_conn_id", "bucket_key", "bucket_name")


def test_sensor_is_serialized_as_a_sensor_with_its_arguments():
    with DAG("s3_wait", schedule=None) as dag:
        S3KeySensor(
            task_id="wait",
            bucket_key=["a/{{ run_id }}", "b/*"],
            bucket_name="reports",
            wildcard_match=True,
            queue="typescript",
        )

    serialized = serialize(dag)["wait"]

    assert serialized["is_stub"] is True
    assert serialized["_is_sensor"] is True
    assert serialized["task_type"] == "S3KeySensor"
    assert serialized["_task_module"] == "airflow.providers.ts.amazon.sensors.s3"
    assert serialized["queue"] == "typescript"
    assert serialized["_operator_kwargs"] == [
        {"name": "bucket_key", "kind": "literal", "value": ["a/{{ run_id }}", "b/*"]},
        {"name": "bucket_name", "kind": "literal", "value": "reports"},
        {"name": "wildcard_match", "kind": "literal", "value": True},
    ]
