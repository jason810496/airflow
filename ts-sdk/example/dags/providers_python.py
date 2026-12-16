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
A Python Dag that runs the TypeScript Amazon provider through ``apache-airflow-providers-ts-amazon``.

``py_write``, ``py_wait`` and ``py_list`` only describe operators that ``@apache-airflow/providers-amazon``
implements. Their queue ``typescript`` routes them to the Node coordinator. No bundle declares them, so the
coordinator starts ``airflow-ts-provider-runner`` from its ``node_modules_path``. ``make_bucket`` and
``py_read`` are Python operators of the same Dag.

``ts_providers_python_unrouted`` leaves the queue out, so the task runs on a Python worker, which cannot run the
operator and fails the task with a message that says to set the queue.
"""

from __future__ import annotations

import datetime

from airflow.providers.amazon.aws.operators.s3 import S3CreateBucketOperator, S3ReadObjectOperator
from airflow.providers.ts.amazon.operators.s3 import S3CreateObjectOperator, S3ListOperator
from airflow.providers.ts.amazon.sensors.s3 import S3KeySensor
from airflow.sdk import DAG

BUCKET = "ts-providers-demo"

with DAG(
    "ts_providers_python",
    schedule=None,
    start_date=datetime.datetime(2026, 1, 1),
    catchup=False,
    tags=["typescript", "providers"],
):
    make_bucket = S3CreateBucketOperator(task_id="make_bucket", bucket_name=BUCKET)
    write = S3CreateObjectOperator(
        task_id="py_write",
        s3_bucket=BUCKET,
        s3_key="py/{{ run_id }}.txt",
        data="from a python dag",
        replace=True,
        queue="typescript",
    )
    wait = S3KeySensor(
        task_id="py_wait",
        bucket_key="py/{{ run_id }}.txt",
        bucket_name=BUCKET,
        queue="typescript",
    )
    listed = S3ListOperator(task_id="py_list", bucket=BUCKET, prefix="py/{{ run_id }}", queue="typescript")
    read = S3ReadObjectOperator(task_id="py_read", s3_bucket=BUCKET, s3_key="py/{{ run_id }}.txt")
    make_bucket >> write >> wait >> listed >> read

with DAG(
    "ts_providers_python_unrouted",
    schedule=None,
    start_date=datetime.datetime(2026, 1, 1),
    catchup=False,
    tags=["typescript", "providers"],
):
    S3ListOperator(task_id="unrouted_list", bucket=BUCKET, prefix="py/")
