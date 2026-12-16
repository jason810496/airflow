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
A Python Dag that the Dag processor refuses: a stub task cannot set its own ``retry_policy``.

A stub task runs on a TypeScript runtime and never evaluates a Python policy, so ``@task.stub`` raises.
"""

from __future__ import annotations

from airflow.sdk import ExceptionRetryPolicy, dag, task


@task.stub(queue="typescript", retry_policy=ExceptionRetryPolicy(rules=[]))
def flaky(): ...


@dag(dag_id="ts_retry_policy_invalid", schedule=None, catchup=False, tags=["typescript", "retry-policy"])
def retry_policy_invalid():
    flaky()


retry_policy_invalid()
