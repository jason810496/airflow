#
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
"""How the sidecar renders the template fields of a language SDK operator: with what context, and how it fails."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from uuid6 import uuid7

from airflow.executors.workloads.task import TaskInstanceDTO
from airflow.sdk._shared.secrets_masker import _secrets_masker
from airflow.sdk.api.datamodels._generated import TaskInstance
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.coordinators._sidecar.comms import SidecarCallDone, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.render import (
    RenderedValues,
    RenderTemplateFieldsCall,
    TemplateRenderError,
    _to_json,
    render,
    router,
)
from airflow.sdk.coordinators._sidecar.process import answer_call, read_reply
from airflow.sdk.execution_time.comms import GetVariable, VariableResult

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_CTX = SidecarContext(xcom=BaseXCom)
_START = datetime(2024, 12, 1, 1, 0, 5, tzinfo=UTC)


def _call(make_ti_context, values: dict, *, map_index: int = -1, **context) -> RenderTemplateFieldsCall:
    return RenderTemplateFieldsCall(
        ti=TaskInstance(
            id=uuid7(),
            task_id="t",
            dag_id="d",
            run_id="r",
            try_number=1,
            dag_version_id=uuid7(),
            map_index=map_index,
        ),
        ti_context=make_ti_context(dag_id="d", run_id="r", **context),
        start_date=_START,
        values=values,
    )


def test_the_template_context_renders_a_nested_value(make_ti_context):
    call = _call(
        make_ti_context,
        {
            "path": "out/{{ run_id }}/{{ ds }}.csv",
            "options": {"key": "{{ dag_run.dag_id }}", "rows": ["{{ ti.task_id }}", 2, None]},
        },
    )

    assert render(call, _CTX) == RenderedValues(
        values={
            "path": "out/r/2024-12-01.csv",
            "options": {"key": "d", "rows": ["t", 2, None]},
        },
        rendered_fields={
            "path": "out/r/2024-12-01.csv",
            "options": {"key": "d", "rows": ["t", 2, None]},
        },
    )


@pytest.mark.parametrize("value", ["plain text", 7, 1.5, True, None, [], {}, "no_file.txt"])
def test_a_value_without_a_template_stays_as_it_is(make_ti_context, value):
    assert render(_call(make_ti_context, {"x": value}), _CTX).values == {"x": value}


def test_the_run_conf_reaches_params(make_ti_context):
    call = _call(make_ti_context, {"x": "{{ params.region }}"}, conf={"region": "eu"})

    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("AIRFLOW__CORE__DAG_RUN_CONF_OVERRIDES_PARAMS", "True")
        assert render(call, _CTX).values == {"x": "eu"}


def test_a_variable_is_read_through_the_supervisor(make_ti_context, mock_supervisor_comms):
    mock_supervisor_comms.send.return_value = VariableResult(key="my_key", value="my-value")

    rendered = render(_call(make_ti_context, {"x": "{{ var.value.my_key }}"}), _CTX)

    assert rendered.values == {"x": "my-value"}
    mock_supervisor_comms.send.assert_any_call(GetVariable(key="my_key"))


def test_the_try_and_start_date_of_the_call_reach_the_context(make_ti_context):
    call = _call(make_ti_context, {"x": "{{ ti.try_number }} {{ ti.start_date.isoformat() }}"})

    assert render(call, _CTX).values == {"x": "1 2024-12-01T01:00:05+00:00"}


def test_the_map_index_reaches_the_context(make_ti_context):
    call = _call(make_ti_context, {"x": "{{ ti.map_index }}"}, map_index=3)

    assert render(call, _CTX).values == {"x": "3"}


def test_an_undefined_variable_fails_with_the_field_name(make_ti_context):
    call = _call(make_ti_context, {"path": "{{ nope.attr }}"})

    with pytest.raises(TemplateRenderError, match=r"'path' failed to render: UndefinedError"):
        render(call, _CTX)


def test_a_syntax_error_fails_with_the_field_name(make_ti_context):
    with pytest.raises(TemplateRenderError, match=r"'path' failed to render: TemplateSyntaxError"):
        render(_call(make_ti_context, {"path": "{{ nope"}), _CTX)


def test_a_value_that_is_not_json_fails_with_the_field_name():
    with pytest.raises(TemplateRenderError, match="'when' rendered to a datetime"):
        _to_json("when", _START)


@pytest.mark.enable_redact
def test_a_secret_is_masked_in_the_rendered_fields_only(make_ti_context):
    _secrets_masker().add_mask("hunter2", None)
    call = _call(make_ti_context, {"url": "db://admin:hunter2@host", "other": "visible"})

    rendered = render(call, _CTX)

    assert rendered.values == {"url": "db://admin:hunter2@host", "other": "visible"}
    assert rendered.rendered_fields == {"url": "db://admin:***@host", "other": "visible"}


def test_the_reply_round_trips_through_a_sidecar_answer(make_ti_context):
    call = _call(make_ti_context, {"x": "{{ run_id }}"})

    done = answer_call(router.handlers[RenderTemplateFieldsCall], call, _CTX)

    assert isinstance(done, SidecarCallDone)
    assert read_reply(call, done) == RenderedValues(values={"x": "r"}, rendered_fields={"x": "r"})


def test_a_failed_render_is_a_failed_call(make_ti_context):
    call = _call(make_ti_context, {"x": "{{ nope"})

    failed = answer_call(router.handlers[RenderTemplateFieldsCall], call, _CTX)

    assert isinstance(failed, SidecarCallFailed)
    assert "TemplateRenderError: Template field 'x' failed to render" in failed.error


def test_the_call_has_a_timeout_and_hides_its_values(make_ti_context):
    call = _call(make_ti_context, {"x": "secret-in-a-template"})

    assert call.get_timeout() > 0
    assert RenderTemplateFieldsCall.error_type is TemplateRenderError
    assert "secret-in-a-template" not in repr(call)


def test_takes_the_task_instance_of_the_executors_workload(make_ti_context):
    valid = _call(make_ti_context, {"x": "{{ ti.task_id }}"})

    call = RenderTemplateFieldsCall(
        ti=TaskInstanceDTO(**valid.ti.model_dump(), pool_slots=1, priority_weight=1),
        ti_context=valid.ti_context,
        start_date=_START,
        values=valid.values,
    )

    assert type(call.ti) is TaskInstance
    assert call.ti == valid.ti
    assert render(call, _CTX).values == {"x": "t"}
