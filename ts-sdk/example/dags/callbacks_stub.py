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
A Python Dag with stub tasks whose TaskHandlers are in ``src/features/callbacks.ts``.

``stub_fail`` fails the run, so the Dag's ``on_failure_callback`` runs in the Dag processor as for any Python Dag.
A stub task takes no callback of its own, since it runs on a TypeScript runtime. ``default_args`` holds one, which
``@task.stub`` drops with a warning, so a Dag-wide default still imports.
"""

from __future__ import annotations

from callbacks_plugin import notify

from airflow.sdk import dag, task


def record_failure(context):
    notify("#stub", context)


@task.stub(queue="typescript")
def stub_ok(): ...


@task.stub(queue="typescript")
def stub_fail(): ...


@dag(
    dag_id="ts_callbacks_stub",
    schedule=None,
    catchup=False,
    tags=["typescript", "callbacks"],
    on_failure_callback=record_failure,
    default_args={"on_failure_callback": record_failure},
)
def callbacks_stub():
    stub_ok() >> stub_fail()


callbacks_stub()
