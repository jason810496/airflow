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

import datetime
from typing import Any

import pytest

from airflow.api_fastapi.execution_api.datamodels.taskinstance import TIProviderOperator
from airflow.api_fastapi.execution_api.services.task_instances import get_provider_operator
from airflow.sdk import DAG, BaseOperator, LangSdkProviderOperator, XComArg
from airflow.serialization.operator_kwargs import build_operator_kwargs
from airflow.serialization.serialized_objects import DagSerialization


class ExampleOperator(LangSdkProviderOperator):
    """Written the way the wrapper generator writes a class."""

    template_fields = ("bucket", "prefix", "tags")
    operator_params = ("bucket", "prefix", "limit", "recursive", "since", "timeout", "tags", "options")

    def __init__(
        self,
        *,
        bucket: str,
        prefix: str = "",
        limit: int | None = None,
        recursive: bool = False,
        since: datetime.datetime | None = None,
        timeout: datetime.timedelta | None = None,
        tags: Any = None,
        options: Any = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.bucket = bucket
        self.prefix = prefix
        self.limit = limit
        self.recursive = recursive
        self.since = since
        self.timeout = timeout
        self.tags = tags
        self.options = options


class ExampleSensor(ExampleOperator):
    _is_sensor = True


class ExampleBranch(ExampleOperator):
    inherits_from_skipmixin = True


class Producer(BaseOperator):
    def __init__(self, *, x: Any = None, **kwargs):
        super().__init__(**kwargs)
        self.x = x

    def execute(self, context):
        return "produced"


def bind(**kwargs) -> list[Any]:
    entries = build_operator_kwargs(ExampleOperator(task_id="list", **kwargs))
    assert entries is not None
    return entries


class TestBuildOperatorKwargs:
    def test_another_operator_has_no_operator_kwargs(self):
        assert build_operator_kwargs(Producer(task_id="producer")) is None

    def test_binds_literals_in_the_order_of_the_constructor(self):
        assert bind(options={"a": 1}, limit=3, bucket="b") == [
            {"name": "bucket", "kind": "literal", "value": "b"},
            {"name": "limit", "kind": "literal", "value": 3},
            {"name": "options", "kind": "literal", "value": {"a": 1}},
        ]

    def test_leaves_out_an_argument_at_its_default(self):
        assert bind(bucket="b", prefix="", limit=None, recursive=False) == [
            {"name": "bucket", "kind": "literal", "value": "b"}
        ]

    @pytest.mark.parametrize(
        ("name", "value"),
        [
            pytest.param("recursive", True, id="other-bool"),
            pytest.param("prefix", "a/", id="other-string"),
            pytest.param("limit", 0, id="zero-is-not-none"),
            pytest.param("recursive", 0, id="int-is-not-the-bool-default"),
        ],
    )
    def test_keeps_an_argument_that_is_not_its_default(self, name, value):
        assert {"name": name, "kind": "literal", "value": value} in bind(bucket="b", **{name: value})

    def test_template_strings_stay_literals(self):
        (_, prefix) = bind(bucket="b", prefix="runs/{{ run_id }}/")

        assert prefix == {"name": "prefix", "kind": "literal", "value": "runs/{{ run_id }}/"}

    def test_binds_a_datetime_and_a_timedelta_with_their_formats(self):
        since = datetime.datetime(2026, 12, 1, 8, 30, tzinfo=datetime.UTC)
        entries = bind(bucket="b", since=since, timeout=datetime.timedelta(minutes=2, milliseconds=500))

        assert entries[1:] == [
            {
                "name": "since",
                "kind": "literal",
                "value": "2026-12-01T08:30:00+00:00",
                "value_schema": {"type": "string", "format": "date-time"},
            },
            {
                "name": "timeout",
                "kind": "literal",
                "value": 120.5,
                "value_schema": {"type": "number", "format": "duration-seconds"},
            },
        ]

    def test_turns_a_set_and_a_tuple_into_lists_and_sorts_the_set(self):
        entries = bind(bucket="b", tags={"b", "c", "a"}, options={"pair": (1, 2)})

        assert entries[1:] == [
            {"name": "tags", "kind": "literal", "value": ["a", "b", "c"]},
            {"name": "options", "kind": "literal", "value": {"pair": [1, 2]}},
        ]

    def test_binds_the_whole_result_of_a_task_for_a_template_field(self):
        with DAG("operator_kwargs_xcom", schedule=None):
            producer = Producer(task_id="producer")
            op = ExampleOperator(task_id="list", bucket="b", prefix=producer.output)

        assert build_operator_kwargs(op) == [
            {"name": "bucket", "kind": "literal", "value": "b"},
            {"name": "prefix", "kind": "xcom", "task_id": "producer"},
        ]

    @pytest.mark.parametrize(
        ("make_value", "message"),
        [
            pytest.param(lambda p: [p.output], "whole result of one task", id="inside-a-list"),
            pytest.param(lambda p: {"key": p.output}, "whole result of one task", id="inside-a-dict"),
            pytest.param(lambda p: p.output.map(str), "whole result of one task", id="mapped-result"),
            pytest.param(
                lambda p: XComArg(p, key="other"), "XCom key 'other', but only the return value", id="key"
            ),
        ],
    )
    def test_refuses_a_result_that_is_not_the_whole_return_value(self, make_value, message):
        with DAG("operator_kwargs_nested_xcom", schedule=None):
            producer = Producer(task_id="producer")
            op = ExampleOperator(task_id="list", bucket="b", tags=make_value(producer))

        with pytest.raises(ValueError, match=rf"Argument 'tags' of task 'list'.*{message}"):
            build_operator_kwargs(op)

    def test_refuses_a_result_for_an_argument_that_is_not_a_template_field(self):
        with DAG("operator_kwargs_not_template", schedule=None):
            producer = Producer(task_id="producer")
            op = ExampleOperator(task_id="list", bucket="b", limit=producer.output)

        with pytest.raises(ValueError, match="Argument 'limit' of task 'list'.*only a template field"):
            build_operator_kwargs(op)

    def test_refuses_the_result_of_a_mapped_task(self):
        with DAG("operator_kwargs_mapped_xcom", schedule=None):
            mapped = Producer.partial(task_id="mapped").expand(x=[1, 2])
            op = ExampleOperator(task_id="list", bucket="b", tags=mapped.output)

        with pytest.raises(ValueError, match="Argument 'tags' of task 'list'.*runs more than once"):
            build_operator_kwargs(op)

    @pytest.mark.parametrize(
        ("name", "value", "message"),
        [
            pytest.param(
                "options", object(), "holds a value of type object, which JSON cannot carry", id="object"
            ),
            pytest.param("options", [datetime.date(2026, 1, 1)], "holds a value of type date,", id="date"),
            pytest.param(
                "options",
                {"when": datetime.datetime(2026, 1, 1)},
                "holds a value of type datetime,",
                id="nested",
            ),
            pytest.param("options", float("nan"), "is nan, which JSON cannot carry", id="nan"),
            pytest.param("options", {1: "a"}, "has a key that is not a string", id="key"),
        ],
    )
    def test_refuses_a_value_that_json_cannot_carry(self, name, value, message):
        with pytest.raises(ValueError, match=rf"Argument {name!r} of task 'list'.*{message}"):
            bind(bucket="b", **{name: value})


def _serialize(dag: DAG) -> dict[str, dict[str, Any]]:
    data = DagSerialization.to_dict(dag)
    DagSerialization.validate_serialized_dag(data)
    return {task["__var"]["task_id"]: task["__var"] for task in data["dag"]["tasks"]}


class TestSerializedDag:
    def test_python_dag_with_a_wrapper_writes_the_provider_task(self):
        with DAG("wrapper_dag", schedule=None) as dag:
            producer = Producer(task_id="producer")
            producer >> ExampleOperator(
                task_id="list", bucket="b", prefix=producer.output, limit=2, queue="typescript"
            )

        task = _serialize(dag)["list"]

        assert task["is_stub"] is True
        assert task["task_type"] == "ExampleOperator"
        assert task["_task_module"] == ExampleOperator.__module__
        assert task["template_fields"] == ["bucket", "prefix", "tags"]
        assert task["queue"] == "typescript"
        assert task["_operator_kwargs"] == [
            {"name": "bucket", "kind": "literal", "value": "b"},
            {"name": "prefix", "kind": "xcom", "task_id": "producer"},
            {"name": "limit", "kind": "literal", "value": 2},
        ]
        assert "_arg_bindings" not in task
        assert _serialize(dag)["producer"]["downstream_task_ids"] == ["list"]

    def test_a_wrapper_without_arguments_still_writes_an_empty_list(self):
        class NoArgumentOperator(LangSdkProviderOperator):
            pass

        with DAG("wrapper_dag_no_arguments", schedule=None) as dag:
            NoArgumentOperator(task_id="run")

        assert _serialize(dag)["run"]["_operator_kwargs"] == []

    def test_a_python_operator_writes_no_operator_kwargs(self):
        with DAG("python_dag", schedule=None) as dag:
            Producer(task_id="producer")

        assert "_operator_kwargs" not in _serialize(dag)["producer"]

    def test_sensor_and_branch_flags_reach_the_serialized_task(self):
        with DAG("wrapper_dag_flags", schedule=None) as dag:
            ExampleSensor(task_id="wait", bucket="b")
            ExampleBranch(task_id="branch", bucket="b")
            ExampleOperator(task_id="plain", bucket="b")

        tasks = _serialize(dag)

        assert tasks["wait"]["_is_sensor"] is True
        assert tasks["branch"]["_can_skip_downstream"] is True
        assert "_is_sensor" not in tasks["plain"]
        assert "_can_skip_downstream" not in tasks["plain"]

    def test_run_context_of_the_task_names_the_wrapper_class_and_its_arguments(self):
        with DAG("wrapper_dag_context", schedule=None) as dag:
            Producer(task_id="producer") >> ExampleOperator(task_id="list", bucket="b")

        loaded = DagSerialization.from_dict(DagSerialization.to_dict(dag))
        provider_operator = get_provider_operator(loaded.task_dict["list"])

        assert provider_operator is not None
        assert TIProviderOperator.model_validate(provider_operator).model_dump(exclude_unset=True) == {
            "classpath": f"{ExampleOperator.__module__}.ExampleOperator",
            "kwargs": [{"name": "bucket", "kind": "literal", "value": "b"}],
            "downstream_task_ids": {"producer": ["list"], "list": []},
        }
