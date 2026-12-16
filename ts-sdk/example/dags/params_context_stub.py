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
A Python Dag whose stub task reads its params in a TypeScript TaskHandler.

The Dag's ``params`` and the task's own ``params`` reach the handler resolved, so it reads them with
``getParams()``. The handler is in ``src/features/params-context.ts``.
"""

from __future__ import annotations

from airflow.sdk import Param, dag, task


@dag(
    dag_id="ts_params_context_stub",
    params={"region": Param("us", enum=["us", "eu"]), "owner": Param(type="string")},
    schedule=None,
    catchup=False,
    tags=["typescript", "example", "params-context"],
)
def ts_params_context_stub():
    @task.stub(queue="typescript", params={"dry_run": Param(False, type="boolean")})
    def stub_params(): ...

    stub_params()


ts_params_context_stub()
