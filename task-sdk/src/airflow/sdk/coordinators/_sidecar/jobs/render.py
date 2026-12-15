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
"""
The template job of the Python sidecar, for the operators of a language SDK runtime.

A runtime sends the literal arguments of an operator. The sidecar renders them with the Jinja environment and
the template context of a Python task, and replies with the rendered values, plus the same values with secrets
masked for display.

A Dag definition has no Python file, so the context comes from a Dag of one placeholder task. It has the run,
the task instance, ``var``, ``conn`` and the Dag run conf for ``params``. It has no Dag ``params`` defaults, no
``template_ext`` file loading, and no macros or filters from the Dag.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from pydantic import BaseModel, Field, JsonValue, TypeAdapter, field_validator

from airflow.sdk.api.datamodels._generated import TaskInstance, TIRunContext
from airflow.sdk.bases.operator import BaseOperator
from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallError
from airflow.sdk.definitions.dag import DAG

if TYPE_CHECKING:
    from airflow.sdk.coordinators._sidecar.context import SidecarContext

_RENDER_TIMEOUT = 60.0
"""Seconds that rendering the fields of one task instance may take."""


class TemplateRenderError(SidecarCallError):
    """A template field failed to render, or rendered to a value that is not JSON."""


class RenderedValues(BaseModel):
    """The reply to a render call: the rendered value of each field, and the same values to display."""

    values: dict[str, JsonValue] = Field(repr=False)
    """What the runtime receives, as rendered."""
    rendered_fields: dict[str, JsonValue] = Field(repr=False)
    """What the supervisor stores for display, with secrets masked."""


class _RenderCall:
    error_type: ClassVar[type[SidecarCallError]] = TemplateRenderError


class RenderTemplateFieldsCall(_RenderCall, SidecarCall[RenderedValues]):
    """Render ``values``, the literal arguments of the task instance ``ti``, as its template fields."""

    type: Literal["RenderTemplateFieldsCall"] = "RenderTemplateFieldsCall"
    ti: TaskInstance
    ti_context: TIRunContext = Field(repr=False)
    start_date: datetime
    values: dict[str, JsonValue] = Field(repr=False)

    @field_validator("ti", mode="before")
    @classmethod
    def _read_the_workloads_model(cls, value: Any) -> Any:
        """Take the worker's ``TaskInstanceDTO``, which has these fields but is another class."""
        if isinstance(value, BaseModel) and not isinstance(value, TaskInstance):
            return value.model_dump()
        return value

    def get_timeout(self) -> float:
        return _RENDER_TIMEOUT


class _RenderOnlyOperator(BaseOperator):
    """The one task of the Dag that a render builds its context from. It never runs."""

    template_fields = ()
    template_ext = ()

    def execute(self, context):
        raise RuntimeError(f"Task {self.task_id!r} only stands in for a render, and does not run here")


router = SidecarRouter()
"""Renders the template fields of a task instance."""


@router.handles(RenderTemplateFieldsCall)
def render(call: RenderTemplateFieldsCall, ctx: SidecarContext) -> RenderedValues:
    from airflow.sdk._shared.secrets_masker import redact
    from airflow.sdk.execution_time.context import set_current_team_name
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance, _serialize_template_field

    set_current_team_name(call.ti_context.dag_run.team_name)
    task = _build_task(call.ti)
    runtime_ti = RuntimeTaskInstance.model_construct(
        **call.ti.model_dump(exclude_unset=True),
        task=task,
        bundle_instance=None,
        _ti_context_from_server=call.ti_context,
        max_tries=call.ti_context.max_tries,
        start_date=call.start_date,
        state=None,
    )
    context = runtime_ti.get_template_context()

    values: dict[str, JsonValue] = {}
    rendered_fields: dict[str, JsonValue] = {}
    for name, value in call.values.items():
        try:
            rendered = task.render_template(value, context)
        except Exception as e:
            raise TemplateRenderError(
                f"Template field {name!r} failed to render: {type(e).__name__}: {e}"
            ) from e
        values[name] = _to_json(name, rendered)
        serialized = _serialize_template_field(rendered, name)
        rendered_fields[name] = TypeAdapter(JsonValue).validate_python(redact(serialized, name))
    return RenderedValues(values=values, rendered_fields=rendered_fields)


def _build_task(ti: TaskInstance) -> BaseOperator:
    with DAG(ti.dag_id, schedule=None):
        return _RenderOnlyOperator(task_id=ti.task_id)


def _to_json(name: str, value: Any) -> JsonValue:
    """Return *value* as plain JSON, which is all a runtime reads."""
    try:
        return json.loads(json.dumps(value, allow_nan=False))
    except (TypeError, ValueError) as e:
        raise TemplateRenderError(
            f"Template field {name!r} rendered to a {type(value).__name__} that is not JSON-serializable: {e}"
        ) from e
