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
A Python Dag that the Dag processor refuses: a stub task cannot set its own callback.

A stub task runs on a TypeScript runtime, where Python callbacks never run, so ``@task.stub`` raises.
"""

from __future__ import annotations

from airflow.sdk import dag, task


def record_failure(context): ...


@task.stub(queue="typescript", on_failure_callback=record_failure)
def stub_with_callback(): ...


@dag(dag_id="ts_callbacks_invalid", schedule=None, catchup=False, tags=["typescript", "callbacks"])
def callbacks_invalid():
    stub_with_callback()


callbacks_invalid()
