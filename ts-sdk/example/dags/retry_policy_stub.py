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
A Python Dag with stub tasks whose TaskHandlers are in ``src/features/retry-policy.ts``.

A TaskHandler takes no retry policy, so ``flaky`` retries by its ``retries`` only. ``default_args`` holds a
policy, which ``@task.stub`` drops with a warning, so a Dag-wide default still imports.
"""

from __future__ import annotations

import datetime

from airflow.sdk import ExceptionRetryPolicy, dag, task


@task.stub(queue="typescript", retries=2, retry_delay=datetime.timedelta(seconds=1))
def flaky(): ...


@task.stub(queue="typescript")
def untyped_options(): ...


@dag(
    dag_id="ts_retry_policy_stub",
    schedule=None,
    catchup=False,
    tags=["typescript", "retry-policy"],
    default_args={"retry_policy": ExceptionRetryPolicy(rules=[])},
)
def retry_policy_stub():
    flaky() >> untyped_options()


retry_policy_stub()
