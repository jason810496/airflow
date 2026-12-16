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
A task loop whose body is TypeScript, with a Python gate.

``improve`` and ``evaluate`` are stub tasks that run in a loop, so ``getLoop()`` reaches their handlers
in ``src/features/task-loop.ts``. ``report`` is outside the loop and takes every iteration of
``evaluate``: Airflow binds that as a sequence, which the handler reads on demand.
"""

from __future__ import annotations

from airflow.sdk import LoopDecision, dag, task, task_group


@task.stub(queue="typescript")
def improve(): ...


@task.stub(queue="typescript")
def evaluate(estimate: float): ...


@task.stub(queue="typescript")
def report(history: list): ...


@dag(
    dag_id="ts_task_loop_stub",
    schedule=None,
    catchup=False,
    tags=["typescript", "example", "loop"],
)
def ts_task_loop_stub():
    @task_group
    def refine():
        evaluate(improve())

    def accurate_enough(*, loop):
        error = loop.result["error"]
        return LoopDecision(stop=error < 1e-6, reason=f"error {error:.2g}")

    refinement = refine.loop(max_iterations=10, until=accurate_enough)
    report(refinement["evaluate"].output)


ts_task_loop_stub()
