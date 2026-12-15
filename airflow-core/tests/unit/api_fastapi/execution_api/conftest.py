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
from __future__ import annotations

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.orm.attributes import flag_modified
from starlette.routing import Mount

from airflow import settings
from airflow.api_fastapi.app import cached_app
from airflow.api_fastapi.execution_api.app import lifespan
from airflow.api_fastapi.execution_api.datamodels.token import TIClaims, TIToken
from airflow.api_fastapi.execution_api.in_process import InProcessExecutionAPI
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.models.serialized_dag import SerializedDagModel
from airflow.sdk import task
from airflow.sdk.api.client import Client
from airflow.utils.state import State


@pytest.fixture(autouse=True)
def _restore_lifespan_registry():
    snapshot = dict(lifespan.registry._services)
    yield
    lifespan.registry._services = snapshot


def _get_execution_api_app(root_app: FastAPI) -> FastAPI:
    """Find the mounted execution API sub-app."""
    for route in root_app.routes:
        if isinstance(route, Mount) and route.path == "/execution" and isinstance(route.app, FastAPI):
            return route.app
    raise RuntimeError("Execution API sub-app not found")


@pytest.fixture
def exec_app(client):
    """Return the execution API sub-app."""
    return _get_execution_api_app(client.app)


@pytest.fixture
def async_db_engine():
    previous_engine, previous_session = settings.async_engine, settings.AsyncSession
    settings._configure_async_session()
    try:
        yield settings.async_engine
    finally:
        settings.async_engine, settings.AsyncSession = previous_engine, previous_session


@pytest.fixture
def client(request: pytest.FixtureRequest, async_db_engine):
    app = cached_app(apps="execution")
    exec_app = _get_execution_api_app(app)

    async def mock_require_auth(request: Request) -> TIToken:
        from uuid import UUID

        raw_id = request.path_params.get(
            "task_instance_id",
            request.path_params.get(
                "connection_test_id",
                request.path_params.get("callback_id", "00000000-0000-0000-0000-000000000000"),
            ),
        )
        try:
            ti_id = UUID(raw_id)
        except ValueError:
            # Raw (uncoerced) path param; fall back so the route's own validation returns 422.
            ti_id = UUID("00000000-0000-0000-0000-000000000000")
        return TIToken(id=ti_id, claims=TIClaims(scope="execution"))

    exec_app.dependency_overrides[require_auth] = mock_require_auth

    with TestClient(app, headers={"Authorization": "Bearer fake"}) as client:
        try:
            yield client
        finally:
            client.portal.call(async_db_engine.dispose)

    exec_app.dependency_overrides.pop(require_auth, None)


@pytest.fixture
def task_sdk_client():
    """
    A Task SDK client that sends its real requests to this tree's Execution API in process.

    It is built the way the Dag processor and triggerer build theirs. Requests carry the
    client's real ``Airflow-API-Version`` header and reach the real routes and database,
    so a mismatch between what the client assumes and what the server does fails here.
    Authorization is bypassed in process; the security tests cover it.
    """
    client = Client(base_url=None, token="", dry_run=True, transport=InProcessExecutionAPI().transport)
    client.base_url = "http://in-process.invalid./"
    # The transport stops its event loop and thread when it is garbage collected.
    with client:
        yield client


@pytest.fixture
def make_provider_operator_ti(dag_maker):
    """
    Build a Dag of three stub tasks, ``build >> write >> notify``, and return the queued ``write`` instance.

    The serialized ``write`` task gets the given ``_operator_kwargs`` and the class of a provider operator,
    as a language SDK writes them. The Python serializer has no writer for them.
    """

    def make(operator_kwargs):
        with dag_maker("provider_operator_dag", serialized=True):

            @task.stub
            def build(): ...

            @task.stub
            def write(): ...

            @task.stub
            def notify(): ...

            build() >> write() >> notify()

        dr = dag_maker.create_dagrun()
        session = dag_maker.session
        row = session.scalar(
            select(SerializedDagModel).where(SerializedDagModel.dag_id == "provider_operator_dag")
        )
        (write,) = (t["__var"] for t in row.data["dag"]["tasks"] if t["__var"]["task_id"] == "write")
        write.update(
            task_type="S3ListOperator",
            _task_module="airflow.providers.amazon.aws.operators.s3",
            _operator_kwargs=operator_kwargs,
        )
        flag_modified(row, "_data")
        for ti in dr.get_task_instances():
            ti.set_state(State.QUEUED)
        session.flush()
        return next(ti for ti in dr.get_task_instances() if ti.task_id == "write")

    return make


@pytest.fixture
def make_callback_defs_ti(dag_maker):
    """
    Build a queued stub task whose serialized form carries the given ``callback_defs``, as a language SDK writes them.

    A mapped task keeps them in ``partial_kwargs``, like the ``has_on_*`` flags. The Python serializer has no
    writer for them.
    """

    def make(callback_defs, *, mapped=False):
        with dag_maker("callback_defs_dag", serialized=True):

            @task.stub(queue="x")
            def load(country: str = "uk"): ...

            if mapped:
                load.expand(country=["uk", "fr"])
            else:
                load()

        dr = dag_maker.create_dagrun()
        session = dag_maker.session
        row = session.scalar(
            select(SerializedDagModel).where(SerializedDagModel.dag_id == "callback_defs_dag")
        )
        (load_task,) = (t["__var"] for t in row.data["dag"]["tasks"])
        (load_task["partial_kwargs"] if mapped else load_task)["callback_defs"] = callback_defs
        flag_modified(row, "_data")
        ti = next(ti for ti in dr.get_task_instances() if ti.map_index in (-1, 0))
        ti.set_state(State.QUEUED)
        session.flush()
        return ti

    return make
