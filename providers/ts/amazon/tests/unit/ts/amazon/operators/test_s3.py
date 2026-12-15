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

import inspect
from typing import Any

import pytest

from airflow.exceptions import SerializationError
from airflow.providers.ts.amazon.operators.s3 import (
    S3CreateObjectOperator,
    S3ListOperator,
    S3ReadObjectOperator,
)
from airflow.sdk import DAG, LangSdkProviderOperator, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.serialization.serialized_objects import DagSerialization

MODULE = "airflow.providers.ts.amazon.operators.s3"
OPERATORS = [S3CreateObjectOperator, S3ListOperator, S3ReadObjectOperator]


def serialize(dag: DAG) -> dict[str, dict[str, Any]]:
    data = DagSerialization.to_dict(dag)
    DagSerialization.validate_serialized_dag(data)
    return {entry["__var"]["task_id"]: entry["__var"] for entry in data["dag"]["tasks"]}


@pytest.mark.parametrize("operator_class", OPERATORS)
def test_operators_are_implemented_in_a_lang_sdk(operator_class):
    assert issubclass(operator_class, LangSdkProviderOperator)
    assert operator_class.is_stub is True


@pytest.mark.parametrize("operator_class", OPERATORS)
def test_operator_params_are_the_constructor_arguments_in_order(operator_class):
    parameters = inspect.signature(operator_class.__init__).parameters

    assert list(operator_class.operator_params) == [
        name for name in parameters if name in operator_class.operator_params
    ]
    assert set(operator_class.operator_params) <= set(parameters)


@pytest.mark.parametrize(
    ("operator_class", "template_fields"),
    [
        (S3CreateObjectOperator, ("aws_conn_id", "data", "s3_bucket", "s3_key")),
        (S3ListOperator, ("aws_conn_id", "bucket", "delimiter", "prefix")),
        (S3ReadObjectOperator, ("aws_conn_id", "s3_bucket", "s3_key")),
    ],
)
def test_template_fields(operator_class, template_fields):
    assert operator_class.template_fields == template_fields


def test_a_python_worker_fails_the_task_and_names_the_queue():
    operator = S3ListOperator(task_id="t", bucket="b")

    with pytest.raises(AirflowFailException, match=r"S3ListOperator is implemented in a Lang SDK.*queue"):
        operator.execute({})


def test_list_operator_serializes_only_the_arguments_that_are_not_defaults():
    with DAG("s3_list", schedule=None) as dag:
        S3ListOperator(task_id="list", bucket="b", prefix="", aws_conn_id="aws_default", queue="typescript")

    serialized = serialize(dag)["list"]

    assert serialized["is_stub"] is True
    assert serialized["task_type"] == "S3ListOperator"
    assert serialized["_task_module"] == MODULE
    assert serialized["queue"] == "typescript"
    assert serialized["_operator_kwargs"] == [{"name": "bucket", "kind": "literal", "value": "b"}]
    assert "_arg_bindings" not in serialized


def test_create_object_operator_serializes_its_arguments_in_constructor_order():
    with DAG("s3_create", schedule=None) as dag:
        S3CreateObjectOperator(
            task_id="write",
            data="hello",
            s3_key="k/{{ run_id }}.txt",
            replace=True,
            aws_conn_id="aws_moto",
        )

    assert serialize(dag)["write"]["_operator_kwargs"] == [
        {"name": "s3_key", "kind": "literal", "value": "k/{{ run_id }}.txt"},
        {"name": "data", "kind": "literal", "value": "hello"},
        {"name": "replace", "kind": "literal", "value": True},
        {"name": "aws_conn_id", "kind": "literal", "value": "aws_moto"},
    ]


def test_create_object_operator_takes_the_result_of_a_task_as_its_data():
    @task
    def build_report():
        return "report"

    with DAG("s3_create_from_task", schedule=None) as dag:
        S3CreateObjectOperator(task_id="write", s3_key="k", data=build_report())

    tasks = serialize(dag)

    assert tasks["write"]["_operator_kwargs"] == [
        {"name": "s3_key", "kind": "literal", "value": "k"},
        {"name": "data", "kind": "xcom", "task_id": "build_report"},
    ]
    assert tasks["build_report"]["downstream_task_ids"] == ["write"]


def test_refuses_the_result_of_a_task_for_an_argument_that_is_not_a_template_field():
    @task
    def build_flag():
        return True

    with DAG("s3_create_flag_from_task", schedule=None) as dag:
        S3CreateObjectOperator(task_id="write", s3_key="k", data="d", replace=build_flag())

    with pytest.raises(SerializationError, match="Argument 'replace' of task 'write'.*only a template field"):
        serialize(dag)


def test_read_object_operator_keeps_an_s3_url_as_the_key():
    with DAG("s3_read", schedule=None) as dag:
        S3ReadObjectOperator(task_id="read", s3_key="s3://reports/daily/a.json")

    assert serialize(dag)["read"]["_operator_kwargs"] == [
        {"name": "s3_key", "kind": "literal", "value": "s3://reports/daily/a.json"}
    ]
