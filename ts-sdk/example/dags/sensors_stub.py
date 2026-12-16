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
A Python Dag whose ``wait_for_report`` stub task is a TypeScript sensor.

The sensor is ``TaskHandler.sensor`` in ``src/features/sensors-deferral.ts``. Python declares a plain
stub task, and the scheduler holds it between pokes with no sensor flag.
"""

from __future__ import annotations

from airflow.sdk import dag, task


@task.stub(queue="typescript")
def wait_for_report(): ...


@task.stub(queue="typescript")
def publish_report(): ...


@dag(dag_id="ts_sensors_stub", schedule=None, catchup=False, tags=["typescript", "sensors"])
def ts_sensors_stub():
    wait_for_report() >> publish_report()


ts_sensors_stub()
