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
A listener that records each hook it gets to ``listener.jsonl`` in ``$CALLBACK_MARK_DIR`` (default ``/tmp``).

The callbacks example uses it to show the hooks fire for the tasks of a Dag definition.

``before_stopping`` gets no task instance, so its line carries the identity of the last task instance this process
saw. A task runner and a sidecar handle one task instance, so that is the one that is stopping.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

from airflow.listeners import hookimpl
from airflow.plugins_manager import AirflowPlugin

_last_task_instance: Any = None


def _mark(hook: str, task_instance: Any = None, **extra: Any) -> None:
    mark_dir = Path(os.environ.get("CALLBACK_MARK_DIR", "/tmp"))
    mark_dir.mkdir(parents=True, exist_ok=True)
    task = getattr(task_instance, "task", None)
    dag = getattr(task, "dag", None)
    state = getattr(task_instance, "state", None)
    line = {
        "hook": hook,
        "dag_id": getattr(task_instance, "dag_id", None),
        "task_id": getattr(task_instance, "task_id", None),
        "run_id": getattr(task_instance, "run_id", None),
        "try_number": getattr(task_instance, "try_number", None),
        "state": getattr(state, "value", state),
        "task_type": getattr(task, "task_type", None),
        "owner": getattr(task, "owner", None),
        "dag_owner": getattr(dag, "owner", None),
        "dag_tags": sorted(getattr(dag, "tags", None) or []),
        "timetable": str(getattr(dag.timetable, "summary", None)) if dag is not None else None,
        **extra,
    }
    with (mark_dir / "listener.jsonl").open("a") as marks:
        marks.write(json.dumps(line, default=str) + "\n")


def _mark_task_hook(hook: str, task_instance: Any, **extra: Any) -> None:
    global _last_task_instance
    _last_task_instance = task_instance
    _mark(hook, task_instance, **extra)


@hookimpl
def on_task_instance_running(previous_state, task_instance):
    _mark_task_hook("on_task_instance_running", task_instance)


@hookimpl
def on_task_instance_success(previous_state, task_instance):
    _mark_task_hook("on_task_instance_success", task_instance)


@hookimpl
def on_task_instance_failed(previous_state, task_instance, error=None):
    _mark_task_hook("on_task_instance_failed", task_instance, error=str(error) if error else None)


@hookimpl
def on_task_instance_skipped(previous_state, task_instance):
    _mark_task_hook("on_task_instance_skipped", task_instance)


@hookimpl
def before_stopping(component):
    _mark("before_stopping", _last_task_instance, component=type(component).__name__)


class CallbacksListenerPlugin(AirflowPlugin):
    """Registers the listener module."""

    name = "callbacks_listener"
    listeners = [sys.modules[__name__]]
