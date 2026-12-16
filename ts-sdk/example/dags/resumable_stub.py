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
A stub task whose TypeScript handler resumes an AWS Glue job after a worker crash.

The first try submits the job and kills the process. The retry reconnects to the job instead of starting a
second one. The handler is in ``src/features/resumable.ts``.
"""

from __future__ import annotations

import datetime

from airflow.sdk import dag, task


@task.stub(queue="typescript", retries=1, retry_delay=datetime.timedelta(seconds=1))
def glue_reconnect_stub(): ...


@dag(
    dag_id="ts_resumable_stub",
    schedule=None,
    catchup=False,
    tags=["typescript", "example", "resumable"],
)
def ts_resumable_stub():
    glue_reconnect_stub()


ts_resumable_stub()
