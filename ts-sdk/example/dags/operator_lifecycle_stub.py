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
A Python Dag whose stub tasks run TypeScript TaskHandlers.

A stub task goes through the same lifecycle runner as an operator class, but it has no template fields and no
``preExecute`` or ``postExecute``. The handlers are in ``src/features/operator-lifecycle.ts``.
"""

from __future__ import annotations

from airflow.sdk import dag, task


@dag(
    dag_id="ts_operator_lifecycle_stub",
    schedule=None,
    catchup=False,
    tags=["typescript", "example", "operator-lifecycle"],
)
def ts_operator_lifecycle_stub():
    @task.stub(queue="typescript")
    def stub_value(): ...

    @task.stub(queue="typescript")
    def stub_nothing(): ...

    stub_value()
    stub_nothing()


ts_operator_lifecycle_stub()
