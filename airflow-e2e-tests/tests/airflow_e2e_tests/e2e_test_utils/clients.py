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

import time
from datetime import UTC, datetime
from functools import cached_property
from http import HTTPStatus
from json import loads

import boto3
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from airflow_e2e_tests.constants import (
    AIRFLOW_WWW_USER_PASSWORD,
    AIRFLOW_WWW_USER_USERNAME,
    DOCKER_COMPOSE_HOST_PORT,
    MOTO_ENDPOINT_URL,
)


def get_s3_client():
    """Return a boto3 S3 client configured to use the local LocalStack endpoint."""
    return boto3.client(
        "s3",
        endpoint_url="http://localhost:4566",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
    )


def get_moto_s3_client():
    """Return a boto3 S3 client configured to use the moto server of the ts_sdk stack."""
    return boto3.client(
        "s3",
        endpoint_url=MOTO_ENDPOINT_URL,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
    )


def get_moto_glue_client():
    """Return a boto3 Glue client configured to use the moto server of the ts_sdk stack."""
    return boto3.client(
        "glue",
        endpoint_url=MOTO_ENDPOINT_URL,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
    )


def get_moto_redshift_data_client():
    """Return a boto3 Redshift Data client configured to use the moto server of the ts_sdk stack."""
    return boto3.client(
        "redshift-data",
        endpoint_url=MOTO_ENDPOINT_URL,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
    )


def create_request_session_with_retries(status_forcelist: list[int]):
    """Create a requests Session with retry logic for handling transient errors."""
    Retry.DEFAULT_BACKOFF_MAX = 32
    retry_strategy = Retry(
        total=10,
        backoff_factor=1,
        status_forcelist=status_forcelist,
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


class AirflowClient:
    """Client for interacting with the Airflow REST API."""

    def __init__(self):
        self.session = create_request_session_with_retries(status_forcelist=[429])

    @cached_property
    def token(self):
        session = create_request_session_with_retries(status_forcelist=[429, 500, 502, 503, 504])

        api_server_url = DOCKER_COMPOSE_HOST_PORT
        if not api_server_url.startswith(("http://", "https://")):
            api_server_url = "http://" + DOCKER_COMPOSE_HOST_PORT

        url = f"{api_server_url}/auth/token"

        login_response = session.post(
            url,
            json={"username": AIRFLOW_WWW_USER_USERNAME, "password": AIRFLOW_WWW_USER_PASSWORD},
        )
        access_token = login_response.json().get("access_token")

        assert access_token, (
            f"Failed to get JWT token from redirect url {url} with status code {login_response}"
        )
        return access_token

    def _make_request(
        self,
        method: str,
        endpoint: str,
        base_url: str = f"http://{DOCKER_COMPOSE_HOST_PORT}/api/v2",
        **kwargs,
    ):
        response = requests.request(
            method=method,
            url=f"{base_url}/{endpoint}",
            headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
            **kwargs,
        )
        response.raise_for_status()
        # DELETE and other no-content responses (204) have an empty body; json() would choke on it.
        return response.json() if response.content else None

    def get_dag(self, dag_id: str):
        return self._make_request(method="GET", endpoint=f"dags/{dag_id}")

    def get_dag_details(self, dag_id: str):
        """Get a Dag's details: its params, owner links, allowed run types and other settings."""
        return self._make_request(method="GET", endpoint=f"dags/{dag_id}/details")

    def get_dag_structure(self, dag_id: str):
        """Get the nodes and edges the UI draws for a Dag, with the setup or teardown role of each task."""
        return self._make_request(
            method="GET",
            endpoint="structure/structure_data",
            base_url=f"http://{DOCKER_COMPOSE_HOST_PORT}/ui",
            params={"dag_id": dag_id},
        )

    def wait_for_dag(self, dag_id: str, timeout: int = 120, check_interval: int = 3):
        """Poll until *dag_id* is registered (parsed & serialized) and reachable via the API.

        On remote CI runners the Dag processor may need extra time to parse & serialize
        new Dag files, so calling ``un_pause_dag`` immediately can return a 404. Retry
        until the Dag exists or *timeout* seconds elapse.
        """
        start = time.monotonic()
        last_error: Exception | None = None
        while time.monotonic() - start < timeout:
            try:
                return self.get_dag(dag_id)
            except requests.HTTPError as exc:
                if exc.response is None or exc.response.status_code != 404:
                    raise
                last_error = exc
            time.sleep(check_interval)
        raise TimeoutError(f"Dag {dag_id} was not registered within {timeout}s. Last error: {last_error}")

    def list_dag_ids(self, tags: list[str]) -> set[str]:
        """List the IDs of the live Dags with any of *tags*; the API leaves out stale Dags by default."""
        dag_ids: set[str] = set()
        limit = 100
        offset = 0
        while True:
            resp = self._make_request(
                method="GET", endpoint="dags", params={"tags": tags, "limit": limit, "offset": offset}
            )
            dag_ids |= {dag["dag_id"] for dag in resp["dags"]}
            offset += len(resp["dags"])
            if not resp["dags"] or offset >= resp["total_entries"]:
                return dag_ids

    def wait_for_dag_ids(
        self, expected: set[str], tags: list[str], timeout: int = 120, check_interval: int = 3
    ):
        """Poll until the live Dags with *tags* are exactly *expected*.

        Raises ``TimeoutError`` naming the expected and the last seen Dag IDs after *timeout* seconds.
        """
        start = time.monotonic()
        seen: set[str] = set()
        while time.monotonic() - start < timeout:
            seen = self.list_dag_ids(tags)
            if seen == expected:
                return
            time.sleep(check_interval)
        raise TimeoutError(
            f"Dag IDs did not become {sorted(expected)} within {timeout}s. Last seen: {sorted(seen)}"
        )

    def un_pause_dag(self, dag_id: str):
        self.wait_for_dag(dag_id)
        return self._make_request(
            method="PATCH",
            endpoint=f"dags/{dag_id}",
            json={"is_paused": False},
        )

    def trigger_dag(self, dag_id: str, json=None):
        self.un_pause_dag(dag_id)

        if json is None:
            json = {}

        return self._make_request(method="POST", endpoint=f"dags/{dag_id}/dagRuns", json=json)

    def wait_for_dag_run(self, dag_id: str, run_id: str, timeout=300, check_interval=5):
        start_time = time.time()
        while time.time() - start_time < timeout:
            state = self.get_dag_run(dag_id=dag_id, run_id=run_id).get("state")
            if state in {"success", "failed"}:
                return state
            time.sleep(check_interval)
        raise TimeoutError(f"DAG run {run_id} for DAG {dag_id} did not complete within {timeout} seconds.")

    def get_xcom_value(
        self,
        dag_id: str,
        task_id: str,
        run_id: str,
        key: str,
        map_index=-1,
        region_id: str | None = None,
        region_index: int | None = None,
    ):
        """Get an XCom entry; ``region_id`` and ``region_index`` select one iteration of a loop task."""
        params: dict = {"map_index": map_index}
        if region_id is not None:
            params.update(region_id=region_id, region_index=region_index)
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/xcomEntries/{key}",
            params=params,
        )

    def get_variable(self, key: str):
        """Get an Airflow Variable via API."""
        return self._make_request(method="GET", endpoint=f"variables/{key}")

    def get_task_state_store(
        self, dag_id: str, run_id: str, task_id: str, key: str | None = None, map_index: int = -1
    ):
        """Get task state store entries, or a single key, for a task instance via API."""
        endpoint = f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/state-store"
        if key is not None:
            endpoint = f"{endpoint}/{key}"
        return self._make_request(method="GET", endpoint=f"{endpoint}?map_index={map_index}")

    def get_durable_execution(self, dag_id: str, run_id: str, task_id: str, map_index: int = -1):
        """Get what each try of a resumable task did with its external job, as the logs banner reads it."""
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/durable",
            base_url=f"http://{DOCKER_COMPOSE_HOST_PORT}/ui",
            params={"map_index": map_index},
        )

    def set_variable(self, key: str, value: str, description: str | None = None):
        """Create or replace an Airflow Variable via API."""
        body = {"key": key, "value": value, "description": description}
        try:
            return self._make_request(method="POST", endpoint="variables", json=body)
        except requests.HTTPError as exc:
            # 409 == it already exists, from an earlier run of the same suite.
            if exc.response is None or exc.response.status_code != HTTPStatus.CONFLICT:
                raise
            return self._make_request(method="PATCH", endpoint=f"variables/{key}", json=body)

    def set_connection(self, connection_id: str, conn_type: str, **fields):
        """Create or replace an Airflow Connection via API; ``fields`` are host, login, extra and the like."""
        body = {"connection_id": connection_id, "conn_type": conn_type, **fields}
        try:
            return self._make_request(method="POST", endpoint="connections", json=body)
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code != HTTPStatus.CONFLICT:
                raise
            return self._make_request(method="PATCH", endpoint=f"connections/{connection_id}", json=body)

    def get_tasks(self, dag_id: str):
        """List a Dag's tasks, with the edges each one carries."""
        return self._make_request(method="GET", endpoint=f"dags/{dag_id}/tasks")

    def get_task_instance_links(self, dag_id: str, run_id: str, task_id: str):
        """Get the extra links of a task instance, keyed by link name."""
        return self._make_request(
            method="GET", endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/links"
        )

    def get_dag_source(self, dag_id: str):
        """Get the source code stored for a Dag's latest version."""
        return self._make_request(method="GET", endpoint=f"dagSources/{dag_id}")

    def get_dag_run(self, dag_id: str, run_id: str):
        """Get a Dag run, with its state, run type and conf."""
        return self._make_request(method="GET", endpoint=f"dags/{dag_id}/dagRuns/{run_id}")

    def get_dag_run_result(self, dag_id: str, run_id: str, timeout: float = 600) -> dict:
        """
        Wait for a Dag run to end and return the last line the ``wait`` endpoint streams.

        The line holds the run's ``state`` and, when a task is marked as the Dag result, ``results``, which
        maps each result task's id to its return value.
        """
        base_url = f"http://{DOCKER_COMPOSE_HOST_PORT}/api/v2"
        response = requests.get(
            f"{base_url}/dags/{dag_id}/dagRuns/{run_id}/wait",
            headers={"Authorization": f"Bearer {self.token}"},
            params={"interval": 1},
            timeout=timeout,
        )
        response.raise_for_status()
        lines = [line for line in response.text.splitlines() if line.strip()]
        return loads(lines[-1])

    def _list_all(self, endpoint: str, key: str, **params) -> list[dict]:
        """Collect every page of a list endpoint; *key* names the list in the response."""
        limit = 100
        items: list[dict] = []
        while True:
            resp = self._make_request(
                method="GET", endpoint=endpoint, params={**params, "limit": limit, "offset": len(items)}
            )
            items.extend(resp[key])
            if not resp[key] or len(items) >= resp["total_entries"]:
                return items

    def list_assets(self, **params) -> list[dict]:
        """List the assets that match *params*, such as ``name_pattern``."""
        return self._list_all("assets", "assets", **params)

    def list_asset_events(self, **params) -> list[dict]:
        """List the asset events that match *params*, such as ``source_run_id``, oldest first."""
        return self._list_all("assets/events", "asset_events", order_by="timestamp", **params)

    def create_asset_event(self, asset_id: int, partition_key: str | None = None, extra: dict | None = None):
        """Record an asset event, as a call to the REST API does; it carries ``from_rest_api`` in its extra."""
        body = {"asset_id": asset_id, "partition_key": partition_key, "extra": extra or {}}
        return self._make_request(method="POST", endpoint="assets/events", json=body)

    def get_upstream_asset_events(self, dag_id: str, run_id: str) -> list[dict]:
        """List the asset events that triggered a Dag run."""
        return self._make_request(
            method="GET", endpoint=f"dags/{dag_id}/dagRuns/{run_id}/upstreamAssetEvents"
        )["asset_events"]

    def list_import_errors(self) -> list[dict]:
        """List the Dag import errors, each with the file name and the stack trace."""
        errors: list[dict] = []
        limit = 100
        while True:
            resp = self._make_request(
                method="GET", endpoint="importErrors", params={"limit": limit, "offset": len(errors)}
            )
            errors.extend(resp["import_errors"])
            if not resp["import_errors"] or len(errors) >= resp["total_entries"]:
                return errors

    def trigger_dag_and_wait(self, dag_id: str, json=None):
        """Trigger a DAG and wait for it to complete."""
        self.un_pause_dag(dag_id)

        resp = self.trigger_dag(dag_id, json=json or {"logical_date": datetime.now(UTC).isoformat()})

        # Wait for the DAG run to complete
        return self.wait_for_dag_run(
            dag_id=dag_id,
            run_id=resp["dag_run_id"],
        )

    def get_task_instances(self, dag_id: str, run_id: str):
        """Get task instances for a given DAG run."""
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances",
        )

    def get_task_instance_tries(self, dag_id: str, run_id: str, task_id: str, map_index: int = -1):
        """List every try of a task instance, oldest first, with the reason a try ended as ``state_reason``."""
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/tries",
            params={"map_index": map_index},
        )["task_instances"]

    def set_task_instance_state(self, dag_id: str, run_id: str, task_id: str, state: str):
        """Set the state of a task instance, as marking it in the UI does."""
        return self._make_request(
            method="PATCH",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}",
            json={"new_state": state},
        )

    def get_hitl_detail(self, dag_id: str, run_id: str, task_id: str, map_index: int = -1):
        """Get the Human-in-the-loop request of a task instance."""
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
        )

    def respond_to_hitl(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        chosen_options: list[str],
        params_input: dict | None = None,
        map_index: int = -1,
    ):
        """Answer the Human-in-the-loop request of a task instance."""
        return self._make_request(
            method="PATCH",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
            json={"chosen_options": chosen_options, "params_input": params_input or {}},
        )

    def list_dag_runs(self, dag_id: str, limit: int = 100, **params):
        """List Dag runs for a given Dag; *params* are query filters such as ``order_by``."""
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns",
            params={"limit": limit, **params},
        )

    def get_task_logs(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        try_number: int = 1,
        map_index: int | None = None,
        region_id: str | None = None,
        region_index: int | None = None,
    ):
        """Get task logs via API; ``region_id`` and ``region_index`` select one iteration of a loop task."""
        endpoint = f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/logs/{try_number}"
        if map_index is not None:
            endpoint += f"?map_index={map_index}"
        params = {"region_id": region_id, "region_index": region_index} if region_id is not None else None
        return self._make_request(
            method="GET",
            endpoint=endpoint,
            params=params,
        )

    def get_deadline_alerts(self, dag_id: str) -> list[dict]:
        """List the deadline alerts a Dag declares, as the UI reads them."""
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/deadlineAlerts",
            base_url=f"http://{DOCKER_COMPOSE_HOST_PORT}/ui",
        )["deadline_alerts"]

    def get_dag_run_deadlines(self, dag_id: str, run_id: str) -> list[dict]:
        """List the deadlines of a Dag run, with the state of the callback each one calls when it is missed."""
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/deadlines",
            base_url=f"http://{DOCKER_COMPOSE_HOST_PORT}/ui",
        )["deadlines"]

    def get_callback_logs(self, dag_id: str, run_id: str, callback_id: str):
        """Get the log of a callback that ran on a worker, such as a deadline callback."""
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/callbacks/{callback_id}/logs",
            base_url=f"http://{DOCKER_COMPOSE_HOST_PORT}/ui",
        )

    def get_event_logs(self, dag_id: str, run_id: str, task_id: str | None = None) -> list[dict]:
        """List the audit log events of a Dag run, or of one of its tasks, oldest first."""
        params = {"dag_id": dag_id, "run_id": run_id, "order_by": "event_log_id"}
        if task_id is not None:
            params["task_id"] = task_id
        return self._make_request(method="GET", endpoint="eventLogs", params=params)["event_logs"]

    def clear_task_instances(self, dag_id: str, run_id: str, **options):
        """
        Clear task instances of a Dag run and queue the Dag run again.

        By default the endpoint turns on ``dry_run`` and ``only_failed``. With these defaults it only lists
        the failed task instances that a clear would select. This method turns both options off and clears
        the selected task instances in any state.
        """
        return self._make_request(
            method="POST",
            endpoint=f"dags/{dag_id}/clearTaskInstances",
            json={"dag_run_id": run_id, "dry_run": False, "only_failed": False, **options},
        )


class TaskSDKClient:
    """Client for interacting with the Task SDK API."""

    def __init__(self):
        pass

    @cached_property
    def client(self):
        from airflow.sdk.api.client import Client

        client = Client(base_url=f"http://{DOCKER_COMPOSE_HOST_PORT}/execution", token="not-a-token")
        return client

    def health_check(self):
        response = self.client.get("health/ping", headers={"Airflow-API-Version": "2025-08-10"})
        return response
