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
from unittest import mock

import pytest
import structlog

from airflow.sdk import BaseOperator, LangSdkProviderOperator
from airflow.sdk.api.datamodels._generated import TaskArgBinding, TaskInstanceState, TIProviderOperator
from airflow.sdk.definitions.xcom_arg import PlainXComArg
from airflow.sdk.execution_time.comms import GetXCom, XComResult
from airflow.sdk.execution_time.provider_operator import (
    ProviderOperatorError,
    _PlaceholderTask,
    build_provider_operator,
)
from airflow.sdk.execution_time.task_runner import run


class EchoOperator(BaseOperator):
    """A provider operator that keeps its arguments."""

    template_fields = ("text", "options")

    def __init__(self, *, text: str = "", options: Any = None, when=None, wait=None, **kwargs):
        super().__init__(**kwargs)
        self.text = text
        self.options = options
        self.when = when
        self.wait = wait

    def execute(self, context):
        return self.text


class StubbedOperator(BaseOperator):
    """The description of an operator that a Lang SDK runtime runs."""

    is_stub = True


class WrapperOperator(LangSdkProviderOperator):
    """A generated Python class for an operator that a Lang SDK implements."""

    operator_params = ("text",)

    def __init__(self, *, text: str = "", **kwargs):
        super().__init__(**kwargs)
        self.text = text


NOT_AN_OPERATOR = object()


def literal(name: str, value: Any, value_format: str | None = None) -> dict[str, Any]:
    binding: dict[str, Any] = {"name": name, "kind": "literal", "value": value}
    if value_format:
        binding["value_schema"] = {"type": "string", "format": value_format}
    return binding


def xcom(name: str, task_id: str) -> dict[str, Any]:
    return {"name": name, "kind": "xcom", "task_id": task_id}


def make_operator(
    kwargs: list[dict[str, Any]] | None = None,
    *,
    classpath: str = f"{__name__}.EchoOperator",
    downstream_task_ids: dict[str, list[str]] | None = None,
) -> TIProviderOperator:
    return TIProviderOperator(
        classpath=classpath,
        kwargs=[TaskArgBinding.model_validate(binding) for binding in kwargs or []],
        downstream_task_ids=downstream_task_ids or {"echo": []},
    )


def build(operator: TIProviderOperator, **kwargs) -> BaseOperator:
    kwargs.setdefault("dag_id", "lang_sdk_dag")
    kwargs.setdefault("task_id", "echo")
    kwargs.setdefault("fileloc", "/dags/lang_sdk_dag.min.mjs")
    return build_provider_operator(operator, **kwargs)


class TestBuildProviderOperator:
    def test_builds_the_operator_with_its_literals_in_a_dag(self):
        task = build(make_operator([literal("text", "hello {{ ds }}"), literal("options", {"a": [1, 2]})]))

        assert isinstance(task, EchoOperator)
        assert (task.task_id, task.text, task.options) == ("echo", "hello {{ ds }}", {"a": [1, 2]})
        assert task.dag.dag_id == "lang_sdk_dag"
        assert task.dag.fileloc == "/dags/lang_sdk_dag.min.mjs"
        assert task.is_stub is False

    def test_converts_a_date_time_and_a_duration_by_their_value_schema(self):
        task = build(
            make_operator(
                [
                    literal("when", "2026-12-15T10:30:00.000Z", "date-time"),
                    literal("wait", 90, "duration-seconds"),
                ]
            )
        )

        assert task.when == datetime.datetime(2026, 12, 15, 10, 30, tzinfo=datetime.UTC)
        assert task.wait == datetime.timedelta(seconds=90)

    def test_a_date_time_without_an_offset_is_utc(self):
        task = build(make_operator([literal("when", "2026-12-15T10:30:00", "date-time")]))

        assert task.when == datetime.datetime(2026, 12, 15, 10, 30, tzinfo=datetime.UTC)

    def test_a_null_literal_is_not_converted(self):
        task = build(make_operator([literal("when", None, "date-time")]))

        assert task.when is None

    @pytest.mark.parametrize(
        ("binding", "message"),
        [
            pytest.param(
                literal("when", "tomorrow", "date-time"), "'when' is not a valid date-time", id="date"
            ),
            pytest.param(
                literal("wait", "soon", "duration-seconds"), "'wait' is not a valid duration", id="span"
            ),
        ],
    )
    def test_a_bad_literal_names_its_argument(self, binding, message):
        with pytest.raises(ProviderOperatorError, match=message):
            build(make_operator([binding]))

    def test_an_xcom_binding_becomes_the_result_of_a_placeholder(self):
        operator = make_operator(
            [xcom("text", "produce")], downstream_task_ids={"produce": ["echo"], "echo": []}
        )

        task = build(operator)

        assert isinstance(task.text, PlainXComArg)
        assert (task.text.operator.task_id, task.text.key) == ("produce", "return_value")
        assert isinstance(task.text.operator, _PlaceholderTask)
        assert task.upstream_task_ids == {"produce"}

    def test_placeholders_keep_the_ids_and_edges_of_the_dag(self):
        operator = make_operator(
            downstream_task_ids={
                "extract": ["transform", "audit"],
                "transform": ["echo"],
                "audit": [],
                "echo": ["load"],
                "load": [],
            }
        )

        task = build(operator)

        dag = task.dag
        assert set(dag.task_dict) == {"extract", "transform", "audit", "echo", "load"}
        assert dag.task_dict["echo"] is task
        assert {tid: sorted(t.downstream_task_ids) for tid, t in dag.task_dict.items()} == {
            "extract": ["audit", "transform"],
            "transform": ["echo"],
            "audit": [],
            "echo": ["load"],
            "load": [],
        }
        assert all(isinstance(t, _PlaceholderTask) for tid, t in dag.task_dict.items() if tid != "echo")

    def test_a_placeholder_does_not_run(self):
        task = build(make_operator(downstream_task_ids={"other": ["echo"], "echo": []}))

        with pytest.raises(RuntimeError, match="'other' is a placeholder"):
            task.dag.task_dict["other"].execute({})

    @pytest.mark.parametrize(
        ("execution_timeout", "expected"),
        [
            pytest.param(30.0, datetime.timedelta(seconds=30), id="positive"),
            pytest.param(0.0, datetime.timedelta(0), id="zero-means-none"),
            pytest.param(-5.0, datetime.timedelta(seconds=-5), id="elapsed"),
        ],
    )
    def test_applies_the_execution_timeout_of_the_run_context(self, execution_timeout, expected):
        task = build(make_operator(), execution_timeout=execution_timeout)

        assert task.execution_timeout == expected

    def test_keeps_the_default_execution_timeout_when_the_run_context_has_none(self):
        default = EchoOperator(task_id="reference").execution_timeout

        assert build(make_operator(), execution_timeout=None).execution_timeout == default

    def test_an_xcom_binding_of_an_argument_that_is_not_a_template_field_is_refused(self):
        operator = make_operator(
            [xcom("when", "produce")], downstream_task_ids={"produce": ["echo"], "echo": []}
        )

        with pytest.raises(ProviderOperatorError, match="only a template field can take a task result"):
            build(operator)

    def test_an_xcom_binding_of_an_unknown_task_is_refused(self):
        with pytest.raises(ProviderOperatorError, match="unknown task 'missing'"):
            build(make_operator([xcom("text", "missing")]))

    @pytest.mark.parametrize(
        ("binding", "name"),
        [
            pytest.param({"name": "text", "kind": "sequence", "task_id": "produce"}, "text", id="sequence"),
            pytest.param({"name": "text", "kind": "param"}, "text", id="param"),
            pytest.param({"kind": "kwargs"}, r"\*\*", id="kwargs"),
        ],
    )
    def test_a_binding_kind_that_a_provider_operator_does_not_take_is_refused(self, binding, name):
        with pytest.raises(ProviderOperatorError, match=rf"Argument '{name}' is a '\w+' binding"):
            build(make_operator([binding], downstream_task_ids={"produce": ["echo"], "echo": []}))

    def test_an_argument_the_operator_does_not_accept_is_refused_with_the_operator_named(self):
        with pytest.raises(
            ProviderOperatorError, match=rf"{__name__}.EchoOperator.*Invalid arguments were passed"
        ):
            build(make_operator([literal("nonexistent", 1)]))

    def test_names_the_missing_provider_when_the_class_cannot_be_imported(self):
        operator = make_operator(classpath="airflow.providers.not_installed.operators.thing.ThingOperator")

        with pytest.raises(ProviderOperatorError, match="is the provider that has it installed"):
            build(operator)

    @pytest.mark.parametrize(
        ("module_body", "error_type"),
        [
            pytest.param(
                "raise RuntimeError('built for another Airflow')", "RuntimeError", id="runtime-error"
            ),
            pytest.param("def broken(:\n", "SyntaxError", id="syntax-error"),
        ],
    )
    def test_a_provider_module_that_fails_to_import_is_refused_with_the_error_named(
        self, tmp_path, monkeypatch, module_body, error_type
    ):
        (tmp_path / "broken_provider_module.py").write_text(module_body)
        monkeypatch.syspath_prepend(str(tmp_path))
        classpath = "broken_provider_module.BrokenOperator"

        with pytest.raises(ProviderOperatorError, match=rf"Cannot import operator {classpath}: {error_type}"):
            build(make_operator(classpath=classpath))

    @pytest.mark.parametrize("name", ["NOT_AN_OPERATOR", "ProviderOperatorError", "build"])
    def test_a_class_path_that_is_not_an_operator_is_refused(self, name):
        with pytest.raises(ProviderOperatorError, match="is not an operator class"):
            build(make_operator(classpath=f"{__name__}.{name}"))

    @pytest.mark.parametrize("name", ["StubbedOperator", "WrapperOperator"])
    def test_an_operator_that_a_lang_sdk_runtime_implements_is_refused(self, name):
        with pytest.raises(ProviderOperatorError, match="implemented in a Lang SDK runtime"):
            build(make_operator(classpath=f"{__name__}.{name}"))


def test_s3_round_trip_with_moto(monkeypatch, create_runtime_ti, mock_supervisor_comms):
    moto = pytest.importorskip("moto")
    boto3 = pytest.importorskip("boto3")
    pytest.importorskip("airflow.providers.amazon")
    for key, value in {
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(key, value)
    s3 = "airflow.providers.amazon.aws.operators.s3"

    def send(*args, **kwargs):
        msg = kwargs.get("msg") or args[0]
        if isinstance(msg, GetXCom):
            assert msg.task_id == "build_report"
            return XComResult(key="return_value", value='{"total": 120}')
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = send

    with moto.mock_aws():
        create_bucket = build(
            make_operator(
                [literal("bucket_name", "reports"), literal("aws_conn_id", None)],
                classpath=f"{s3}.S3CreateBucketOperator",
                downstream_task_ids={"write_report": []},
            ),
            task_id="create_bucket",
        )
        create_bucket.execute({})

        write_report = build(
            make_operator(
                [
                    literal("s3_bucket", "reports"),
                    literal("s3_key", "runs/{{ run_id }}.json"),
                    xcom("data", "build_report"),
                    literal("aws_conn_id", None),
                ],
                classpath=f"{s3}.S3CreateObjectOperator",
                downstream_task_ids={"build_report": ["write_report"], "write_report": []},
            ),
            task_id="write_report",
        )
        ti = create_runtime_ti(task=write_report, dag_id="lang_sdk_dag")
        run(
            ti,
            context=ti.get_template_context(),
            log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger),
        )

        stored = boto3.client("s3").get_object(Bucket="reports", Key="runs/test_run.json")["Body"].read()

    assert ti.state == TaskInstanceState.SUCCESS
    assert stored == b'{"total": 120}'
