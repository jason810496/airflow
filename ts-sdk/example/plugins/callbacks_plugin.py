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
Python callbacks and a deadline reference that the callbacks example names by import path.

``notify`` appends what its context holds to ``py-callbacks.jsonl`` in ``$CALLBACK_MARK_DIR`` (default ``/tmp``).
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any

from airflow.plugins_manager import AirflowPlugin
from airflow.sdk import BaseDeadlineReference, deadline_reference

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

log = logging.getLogger(__name__)


def _mark(line: dict[str, Any]) -> None:
    mark_dir = Path(os.environ.get("CALLBACK_MARK_DIR", "/tmp"))
    mark_dir.mkdir(parents=True, exist_ok=True)
    with (mark_dir / "py-callbacks.jsonl").open("a") as marks:
        marks.write(json.dumps(line, default=str) + "\n")


def notify(channel: str, context: dict[str, Any] | None = None) -> None:
    """Record that a callback ran, with what its context holds."""
    context = context or {}
    ti = context.get("ti")
    dag_run = context.get("dag_run")
    exception = context.get("exception")
    log.info("python callback notify %s", channel)
    _mark(
        {
            "channel": channel,
            "task": getattr(ti, "task_id", None),
            "dag_id": getattr(dag_run, "dag_id", None) or getattr(ti, "dag_id", None),
            "run_id": getattr(dag_run, "run_id", None) or getattr(ti, "run_id", None),
            "reason": context.get("reason"),
            "exception": str(exception) if exception else None,
        }
    )


@deadline_reference()
class EveryRun(BaseDeadlineReference):
    """A deadline reference that counts from the time the Dag run was queued."""

    def _evaluate_with(self, *, session: Session, dagrun) -> Any:
        return dagrun.queued_at


class CallbacksPlugin(AirflowPlugin):
    """Registers the deadline reference, so the Dag processor can build it from its import path."""

    name = "callbacks_plugin"
    deadline_references = [EveryRun]
