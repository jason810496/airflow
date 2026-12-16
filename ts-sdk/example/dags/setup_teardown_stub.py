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
A setup and a teardown whose stub tasks run in TypeScript.

Python marks the roles, so the scheduler and the Dag run state treat them as in any Python Dag.
The handlers are in ``src/features/setup-teardown.ts``.
"""

from __future__ import annotations

from airflow.sdk import dag, setup, task, teardown


@setup
@task.stub(queue="typescript")
def create_cluster(): ...


@task.stub(queue="typescript")
def run_query(cluster_id: str): ...


@teardown(on_failure_fail_dagrun=True)
@task.stub(queue="typescript")
def delete_cluster(cluster_id: str): ...


@dag(
    dag_id="ts_setup_teardown_stub",
    schedule=None,
    catchup=False,
    tags=["typescript", "example", "setup-teardown"],
)
def ts_setup_teardown_stub():
    cluster = create_cluster()
    queried = run_query(cluster)
    delete_cluster(cluster).as_teardown(setups=cluster) << queried


ts_setup_teardown_stub()
