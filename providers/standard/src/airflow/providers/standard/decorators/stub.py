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

import ast
import logging
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import (
    DecoratedOperator,
    TaskDecorator,
    task_decorator_factory,
)

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context

log = logging.getLogger(__name__)

# Task callbacks and email never run for a stub task, which executes on a Lang SDK runtime.
# email_on_failure and email_on_retry are not listed: they default to True and only matter with email.
_CALLBACK_FIELDS = (
    "on_execute_callback",
    "on_success_callback",
    "on_failure_callback",
    "on_retry_callback",
    "on_skipped_callback",
)
_REJECTED_FIELDS = (*_CALLBACK_FIELDS, "email")


def _is_set(value: Any) -> bool:
    """Return whether a field holds a value: not ``None`` and not an empty callback list."""
    if isinstance(value, (list, tuple)):
        return bool(value)
    return value is not None


def _drop_default_args_fields(task: DecoratedOperator, fields: Sequence[str]) -> None:
    """
    Reset ``fields`` that the task took from ``default_args``, and warn.

    Call it after ``__init__`` and after rejecting the fields the task set itself, so a value that is
    still set can only come from ``default_args``.
    """
    dropped = [field for field in fields if _is_set(getattr(task, field, None))]
    if not dropped:
        return
    for field in dropped:
        setattr(task, field, [] if field in _CALLBACK_FIELDS else None)
    log.warning(
        "Ignoring %s from default_args for stub task %r: it runs on a Lang SDK runtime that "
        "does not evaluate it.",
        ", ".join(dropped),
        task.task_id,
    )


class _StubOperator(DecoratedOperator):
    custom_operator_name: str = "@task.stub"

    # Read by core Dag serialization to materialize the TaskFlow arg-binding spec.
    is_stub: bool = True

    def __init__(
        self,
        *,
        python_callable: Callable,
        task_id: str,
        **kwargs,
    ) -> None:
        # A retry_policy is user Python evaluated in-process by the task runner. Stub tasks
        # execute on a remote/native worker via the Task Execution Interface and never run the
        # Python task runner, so the policy would silently never fire. Reject one set on the task,
        # and drop one inherited from default_args so a Dag-wide default does not break the Dag.
        # (retries is fine -- the server computes retry eligibility regardless of runtime.)
        if kwargs.get("retry_policy") is not None:
            raise ValueError(
                "@task.stub does not support `retry_policy`: it runs Python in-process, but stub "
                "tasks execute on a lang-sdk runtime and never evaluate the policy. Use `retries` "
                "instead."
            )
        rejected = [field for field in _REJECTED_FIELDS if _is_set(kwargs.get(field))]
        if rejected:
            raise ValueError(
                f"@task.stub does not support {', '.join(f'`{field}`' for field in rejected)}: stub "
                "tasks run on a Lang SDK runtime, where Python callbacks and email never run. "
                "Declare the callback on the Dag instead."
            )
        super().__init__(
            python_callable=python_callable,
            task_id=task_id,
            **kwargs,
        )
        _drop_default_args_fields(self, ("retry_policy", *_REJECTED_FIELDS))
        # Validate python callable
        module = ast.parse(self.get_python_source())

        if len(module.body) != 1:
            raise RuntimeError("Expected a single statement")
        fn = module.body[0]
        if not isinstance(fn, ast.FunctionDef):
            raise RuntimeError("Expected a single sync function")
        for stmt in fn.body:
            if isinstance(stmt, ast.Pass):
                continue
            if isinstance(stmt, ast.Expr):
                if isinstance(stmt.value, ast.Constant) and isinstance(stmt.value.value, (str, type(...))):
                    continue

            raise ValueError(
                f"Functions passed to @task.stub must be an empty function (`pass`, or `...` only) (got {stmt})"
            )

        ...

    def execute(self, context: Context) -> Any:
        raise RuntimeError(
            "@task.stub should not be executed directly -- we expected this to go to a remote worker. "
            "Check your pool and worker configs"
        )


def stub(
    python_callable: Callable | None = None,
    queue: str | None = None,
    executor: str | None = None,
    **kwargs,
) -> TaskDecorator:
    """
    Define a stub task in the DAG.

    Stub tasks exist in the Dag graph only, but the execution must happen in an external
    environment via the Task Execution Interface.

    """
    return task_decorator_factory(
        decorated_operator_class=_StubOperator,
        python_callable=python_callable,
        queue=queue,
        executor=executor,
        **kwargs,
    )
