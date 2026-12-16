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
"""Python Dags whose stub tasks use their assets from a TypeScript TaskHandler."""

from __future__ import annotations

from airflow.sdk import Asset, AssetAlias, dag, task

ORDERS = Asset(
    name="ts_orders", uri="file:///tmp/airflow-assets/orders", group="sales", extra={"owner": "ts"}
)
EXPORTS = AssetAlias(name="ts_daily_exports", group="sales")
STUB_ORDERS = Asset(name="ts_stub_orders", uri="file:///tmp/airflow-assets/stub_orders")
STUB_QUIET = Asset(name="ts_stub_quiet", uri="file:///tmp/airflow-assets/stub_quiet")
STUB_EACH = Asset(name="ts_stub_each", uri="file:///tmp/airflow-assets/stub_each")


@dag(schedule=None)
def ts_assets_stub():
    @task.stub(queue="typescript", inlets=[Asset.ref(name="ts_orders")], outlets=[ORDERS, EXPORTS])
    def emit_stub(): ...

    emit_stub()


ts_assets_stub()


@dag(schedule=None)
def ts_assets_stub_flow():
    @task.stub(queue="typescript", outlets=[STUB_ORDERS])
    def produce_stub(): ...

    @task.stub(queue="typescript", inlets=[STUB_ORDERS])
    def consume_stub(): ...

    @task.stub(queue="typescript", outlets=[STUB_QUIET])
    def quiet_stub(): ...

    @task.stub(queue="typescript", outlets=[Asset.ref(name="ts_stub_quiet")])
    def ref_out_stub(): ...

    @task.stub(queue="typescript", outlets=[STUB_EACH])
    def each_stub(n: int): ...

    @task.stub(queue="typescript")
    def bare_stub(): ...

    produce_stub() >> consume_stub()
    quiet_stub() >> ref_out_stub()
    each_stub.expand(n=[1, 2, 3])
    bare_stub()


ts_assets_stub_flow()


@dag(schedule=[STUB_ORDERS])
def ts_assets_stub_triggered():
    @task.stub(queue="typescript", inlets=[STUB_ORDERS])
    def react_stub(): ...

    react_stub()


ts_assets_stub_triggered()
