#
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
"""The sidecar that the Dag processor runs while it parses a Dag file: its app, and a real process serving it."""

from __future__ import annotations

import selectors
import time
from typing import Any, Literal
from unittest.mock import patch

import pytest
import structlog
from pydantic import BaseModel
from uuid6 import uuid7

from airflow.example_dags.plugins.custom_partition_mapper import PrefixStripMapper
from airflow.example_dags.plugins.custom_partition_timetable import ScheduledRuntimePartitionTimetable
from airflow.sdk.coordinators._sidecar.app import SidecarApp, SidecarRouter
from airflow.sdk.coordinators._sidecar.client import SidecarClient
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import parse as parse_job
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuildPartitionMapperRef,
    BuildTimetableRef,
    BuiltPartitionMapper,
    BuiltTimetable,
    NormalizeAssetUri,
    NormalizedAssetUri,
    ParseReplies,
    RequestError,
    ResolveParseRequests,
)
from airflow.sdk.coordinators._sidecar.parse import build_parse_sidecar_app, run_parse_sidecar
from airflow.sdk.coordinators._sidecar.process import serve
from airflow.sdk.execution_time.comms import GetVariable

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_LOG = structlog.get_logger(logger_name="parse")


class _Asked(BaseModel):
    key: str


class _AskVariable(SidecarCall[_Asked]):
    key: str
    type: Literal["AskVariable"] = "AskVariable"


_ask_router = SidecarRouter()


@_ask_router.handles(_AskVariable)
def _ask_variable(call: _AskVariable, ctx: SidecarContext) -> _Asked:
    from airflow.sdk.execution_time import task_runner

    task_runner.SUPERVISOR_COMMS.send(GetVariable(key=call.key))
    return _Asked(key=call.key)


def _serve_ask_variable() -> None:
    serve(SidecarApp.build(_ask_router), SidecarContext())


def test_the_parse_sidecar_runs_the_parse_job():
    assert dict(build_parse_sidecar_app().handlers) == dict(parse_job.router.handlers)


@patch("airflow.sdk.coordinators._sidecar.parse.serve", autospec=True)
def test_the_parse_sidecar_serves_without_an_xcom_backend(mock_serve):
    run_parse_sidecar()

    app, ctx = mock_serve.call_args.args
    assert app == build_parse_sidecar_app()
    assert ctx == SidecarContext()
    with pytest.raises(RuntimeError, match="no XCom backend"):
        ctx.get_xcom()


@pytest.fixture
def selector():
    with selectors.DefaultSelector() as selector:
        yield selector


@pytest.fixture
def start_client(selector):
    """Return a function that starts a ``SidecarClient`` without an API client, with a forked process."""
    clients: list[SidecarClient] = []

    def start(app: SidecarApp, target: Any) -> SidecarClient:
        client = SidecarClient(
            id=uuid7(), api_client=None, logger=_LOG, selector=selector, app=app, target=target
        )
        clients.append(client)
        return client

    with patch(
        "airflow.sdk.coordinators._sidecar.process.task_process_uses_exec", autospec=True, return_value=False
    ):
        yield start
    for client in clients:
        client.close()


def _run(client: SidecarClient, call: SidecarCall[Any], limit: float = 20.0) -> Any:
    """Send ``call`` and service the process until the call is finished."""
    outcomes: list[Any] = []
    client.call(call, outcomes.append)
    deadline = time.monotonic() + limit
    while not outcomes:
        assert time.monotonic() < deadline, "The Python sidecar did not answer the call"
        if (sidecar := client._current) is not None:
            sidecar.service(0.1)
        client.check_deadlines()
    return outcomes[0]


def test_a_real_sidecar_answers_a_call_without_an_api_client(start_client):
    client = start_client(build_parse_sidecar_app(), run_parse_sidecar)
    call = ResolveParseRequests(
        requests=[
            NormalizeAssetUri(uri="GS://bucket/key/", location="/a"),
            NormalizeAssetUri(uri="airflow://reserved", location="/b"),
            NormalizeAssetUri(uri="gs://bucket/other/", location="/c"),
        ],
        timeout=30,
    )

    outcome = _run(client, call)

    assert outcome == ParseReplies(
        replies=[
            NormalizedAssetUri(uri="gs://bucket/key"),
            RequestError(error="ValueError: Asset scheme 'airflow' is reserved"),
            NormalizedAssetUri(uri="gs://bucket/other"),
        ]
    )


def test_a_real_sidecar_answers_another_call_after_the_first(start_client):
    client = start_client(build_parse_sidecar_app(), run_parse_sidecar)

    first = _run(client, ResolveParseRequests(requests=[NormalizeAssetUri(uri="gs://b/one/", location="/a")]))
    second = _run(
        client, ResolveParseRequests(requests=[NormalizeAssetUri(uri="gs://b/two/", location="/a")])
    )

    assert [first.replies, second.replies] == [
        [NormalizedAssetUri(uri="gs://b/one")],
        [NormalizedAssetUri(uri="gs://b/two")],
    ]


def test_a_real_sidecar_builds_a_partition_mapper_of_a_plugin(start_client):
    client = start_client(build_parse_sidecar_app(), run_parse_sidecar)
    path = "airflow.example_dags.plugins.custom_partition_mapper.PrefixStripMapper"
    call = ResolveParseRequests(
        requests=[BuildPartitionMapperRef(import_path=path, kwargs={"prefix": "eu"}, location="/mapper")],
        timeout=30,
    )

    # The forked process inherits the patch.
    with patch(
        "airflow.plugins_manager.get_partition_mapper_plugins",
        autospec=True,
        return_value={path: PrefixStripMapper},
    ):
        outcome = _run(client, call)

    assert outcome == ParseReplies(
        replies=[
            BuiltPartitionMapper(envelope={"__type": path, "__var": {"prefix": "eu", "separator": "::"}})
        ]
    )


def test_a_real_sidecar_builds_a_timetable_of_a_plugin(start_client):
    client = start_client(build_parse_sidecar_app(), run_parse_sidecar)
    path = "airflow.example_dags.plugins.custom_partition_timetable.ScheduledRuntimePartitionTimetable"
    call = ResolveParseRequests(
        requests=[
            BuildTimetableRef(
                import_path=path, kwargs={"cron": "0 5 * * *", "timezone": "UTC"}, location="/timetable"
            )
        ],
        timeout=30,
    )

    # The forked process inherits the patch.
    with patch(
        "airflow.plugins_manager.get_timetables_plugins",
        autospec=True,
        return_value={path: ScheduledRuntimePartitionTimetable},
    ):
        outcome = _run(client, call)

    assert outcome == ParseReplies(
        replies=[
            BuiltTimetable(
                envelope={
                    "__type": path,
                    "__var": {
                        "expression": "0 5 * * *",
                        "timezone": "UTC",
                        "interval": 0.0,
                        "run_immediately": False,
                    },
                }
            )
        ]
    )


def test_a_real_sidecar_fails_a_call_that_runs_past_its_timeout(start_client):
    def slow(scheme: str):
        time.sleep(60)

    client = start_client(build_parse_sidecar_app(), run_parse_sidecar)
    call = ResolveParseRequests(requests=[NormalizeAssetUri(uri="gs://b/one/", location="/a")], timeout=0.5)

    # The forked process inherits the patch.
    with patch("airflow.sdk.definitions.asset._get_uri_normalizer", autospec=True, side_effect=slow):
        outcome = _run(client, call)

    assert outcome == SidecarCallFailed(
        error="ResolveParseRequests did not finish within its timeout of 0.5s"
    )


def test_a_sidecar_without_an_api_client_answers_a_request_for_the_api_server_with_an_error(start_client):
    client = start_client(SidecarApp.build(_ask_router), _serve_ask_variable)

    outcome = _run(client, _AskVariable(key="token"))

    assert isinstance(outcome, SidecarCallFailed)
    assert "GetVariable needs the API server, which this sidecar lacks" in outcome.error
