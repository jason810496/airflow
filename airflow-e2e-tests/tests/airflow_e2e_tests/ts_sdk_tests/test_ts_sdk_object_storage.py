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
End-to-end tests of object storage paths in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_object_storage.py -xvs

``ts-sdk/example/src/features/object-storage.ts`` declares four Dags. ``ts_object_storage_xcom`` passes paths
between tasks, ``ts_object_storage_local`` reads and writes local files, ``ts_object_storage_memory_s3`` uses
the OpenDAL storage package for memory paths and for S3 on the stack's moto server, and
``ts_object_storage_services`` checks the schemes and connection errors of the GCS and Azure backends.
``ts_object_storage_stub`` is a Python Dag whose stub tasks exchange paths with Python tasks.

The tests read the XCom values, the task logs, the objects in moto, and the Variables that the checking tasks
of the S3 and service Dags set when every upstream result is as expected.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from http import HTTPStatus

import pytest
import requests
from botocore.exceptions import ClientError

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient, get_moto_s3_client

_TS_TASK_TIMEOUT = 600
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120

_XCOM_DAG_ID = "ts_object_storage_xcom"
_LOCAL_DAG_ID = "ts_object_storage_local"
_S3_DAG_ID = "ts_object_storage_memory_s3"
_SERVICES_DAG_ID = "ts_object_storage_services"
_STUB_DAG_ID = "ts_object_storage_stub"
_DAG_IDS = [_XCOM_DAG_ID, _LOCAL_DAG_ID, _S3_DAG_ID, _SERVICES_DAG_ID, _STUB_DAG_ID]

_S3_CHECKS_VARIABLE = "ts_object_storage_memory_s3_checks"
_SERVICES_CHECKS_VARIABLE = "ts_object_storage_services_checks"

_BUCKET = "demo"
_MIB = 1024 * 1024
_AZURE_SECRET = "e2e-not-a-secret"

# The connections the Dags read besides ``aws_default``. Each ``*_bad`` one sets a field a backend cannot map.
_CONNECTIONS = [
    {
        "connection_id": "aws_saml",
        "conn_type": "aws",
        "extra": json.dumps({"assume_role_method": "saml"}),
    },
    {
        "connection_id": "google_cloud_default",
        "conn_type": "google_cloud_platform",
        "extra": json.dumps({"is_anonymous": True}),
    },
    {
        "connection_id": "gcp_bad",
        "conn_type": "google_cloud_platform",
        "extra": json.dumps({"num_retries": 3}),
    },
    {
        "connection_id": "adls_default",
        "conn_type": "adls",
        "host": "myaccount",
        "extra": json.dumps({"sas_token": "sv=2022&sig=e2e"}),
    },
    {
        "connection_id": "adls_bad",
        "conn_type": "adls",
        "host": "myaccount",
        "extra": json.dumps(
            {"connection_string": f"AccountName=myaccount;AccountKey={_AZURE_SECRET}"},
        ),
    },
]

_ENVELOPE_CLASS = "airflow.sdk.io.path.ObjectStoragePath"


def _envelope(path: str, conn_id: str | None, kwargs: dict | None = None) -> dict:
    """The XCom form of a path, as the Python ``ObjectStoragePath`` serializes it."""
    return {
        "__classname__": _ENVELOPE_CLASS,
        "__version__": 1,
        "__data__": {"path": path, "conn_id": conn_id, "kwargs": kwargs or {}},
    }


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    states: dict[str, str]

    def xcom(self, task_id: str):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value"
        )["value"]

    def log(self, task_id: str, until: str) -> str:
        """The log of the first try, once it shows ``until``."""
        deadline = time.monotonic() + _LOG_FETCH_TIMEOUT
        while True:
            resp = self.client.get_task_logs(dag_id=self.dag_id, run_id=self.run_id, task_id=task_id)
            text = "\n".join(str(entry) for entry in resp.get("content", []) if isinstance(entry, dict))
            if until in text or time.monotonic() > deadline:
                return text
            time.sleep(3)


def _trigger(client: AirflowClient, dag_id: str) -> str:
    client.un_pause_dag(dag_id)
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]


def _finish(client: AirflowClient, dag_id: str, run_id: str) -> _Run:
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_TS_TASK_TIMEOUT)
    listing = client.get_task_instances(dag_id=dag_id, run_id=run_id)
    assert len(listing["task_instances"]) == listing["total_entries"], "the listing is paged"
    states = {ti["task_id"]: ti["state"] for ti in listing["task_instances"]}
    return _Run(client=client, dag_id=dag_id, run_id=run_id, state=state, states=states)


def _object_keys(s3, prefix: str) -> list[str]:
    listing = s3.list_objects_v2(Bucket=_BUCKET, Prefix=prefix)
    return sorted(entry["Key"] for entry in listing.get("Contents", []))


def _object_body(s3, key: str) -> str:
    return s3.get_object(Bucket=_BUCKET, Key=key)["Body"].read().decode()


@pytest.fixture(scope="module")
def s3():
    """A moto S3 client, with the bucket the example paths name."""
    s3 = get_moto_s3_client()
    try:
        s3.create_bucket(Bucket=_BUCKET)
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
            raise
    return s3


@pytest.fixture(scope="module")
def client(s3) -> AirflowClient:
    client = AirflowClient()
    for dag_id in _DAG_IDS:
        client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    for connection in _CONNECTIONS:
        client.set_connection(**connection)
    # A value an earlier run left must not pass for this run's checks.
    for key in (_S3_CHECKS_VARIABLE, _SERVICES_CHECKS_VARIABLE):
        client.set_variable(key, "pending")
    return client


@pytest.fixture(scope="module")
def runs(client: AirflowClient) -> dict[str, _Run]:
    """One finished run of every Dag; the runs go in parallel."""
    run_ids = {dag_id: _trigger(client, dag_id) for dag_id in _DAG_IDS}
    return {dag_id: _finish(client, dag_id, run_id) for dag_id, run_id in run_ids.items()}


def _variable(client: AirflowClient, key: str) -> str | None:
    try:
        return client.get_variable(key)["value"]
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == HTTPStatus.NOT_FOUND:
            return None
        raise


@pytest.mark.parametrize(
    ("dag_id", "tasks"),
    [
        pytest.param(
            _XCOM_DAG_ID,
            ["make_path", "read_path", "literal_path", "nested_paths"],
            id="paths between tasks",
        ),
        pytest.param(
            _LOCAL_DAG_ID,
            ["write_local", "read_local", "copy_move_local", "missing_backend", "missing_file"],
            id="local files",
        ),
        pytest.param(
            _S3_DAG_ID,
            [
                "memory_roundtrip",
                "s3_write",
                "s3_read",
                "s3_copy_move",
                "s3_missing",
                "s3_stream_large",
                "s3_bad_conn_field",
                "record_checks",
            ],
            id="memory and S3",
        ),
        pytest.param(
            _SERVICES_DAG_ID,
            [
                "list_services",
                "service_paths",
                "unserved_scheme",
                "gcs_bad_conn_field",
                "adls_bad_conn_field",
                "abfs_wrong_connection_type",
                "record_service_checks",
            ],
            id="GCS and Azure backends",
        ),
        pytest.param(
            _STUB_DAG_ID,
            [
                "python_make_path",
                "ts_read_path",
                "ts_literal_path",
                "ts_make_path",
                "ts_write_back",
                "ts_service_paths",
                "py_check",
                "py_check_services",
            ],
            id="a Python Dag with stub tasks",
        ),
    ],
)
def test_every_task_succeeds(runs, dag_id, tasks):
    run = runs[dag_id]

    assert run.states == dict.fromkeys(tasks, "success")
    assert run.state == "success"


# Paths as XCom values.


def test_a_path_is_pushed_as_the_envelope_python_reads(runs):
    run = runs[_XCOM_DAG_ID]

    assert run.xcom("make_path") == _envelope("s3://aws_default@demo/reports/a.json", "aws_default")


def test_a_task_reads_the_parts_of_a_path_it_receives(runs):
    run = runs[_XCOM_DAG_ID]

    assert run.xcom("read_path") == {
        "text": "s3://aws_default@demo/reports/a.json",
        "parent": "s3://aws_default@demo/reports",
        "name": "a.json",
    }
    log = run.log("read_path", until="key=reports/a.json")
    assert (
        "path=s3://aws_default@demo/reports/a.json protocol=s3 connId=aws_default key=reports/a.json" in log
    )


def test_a_literal_path_keeps_its_storage_options(runs):
    run = runs[_XCOM_DAG_ID]

    assert run.xcom("literal_path") == _envelope(
        "s3://aws_default@demo/literal/child.txt", "aws_default", {"anon": True}
    )
    assert "literal path=s3://aws_default@demo/literal/ container=demo" in run.log(
        "literal_path", until="container=demo"
    )


def test_paths_inside_an_object_are_pushed_as_envelopes(runs):
    assert runs[_XCOM_DAG_ID].xcom("nested_paths") == {
        "files": [
            _envelope("s3://aws_default@demo/a.json", "aws_default"),
            _envelope("file:///tmp/os-demo/b.json", None),
        ],
        "count": 2,
    }


# Local files.


def test_a_task_writes_a_local_file_and_the_next_task_reads_it(runs):
    run = runs[_LOCAL_DAG_ID]

    assert run.xcom("write_local") == _envelope(f"file:///tmp/os-demo/{run.run_id}/report.txt", None)
    log = run.log("read_local", until="read:")
    assert "read: hello object storage size=20 exists=true listing=[report.txt]" in log


def test_a_copy_and_a_move_leave_the_moved_file_and_the_original(runs):
    run = runs[_LOCAL_DAG_ID]

    assert run.xcom("copy_move_local") == ["moved.txt", "report.txt"]
    assert "after: moved.txt,report.txt" in run.log("copy_move_local", until="after:")


def test_a_scheme_without_a_backend_names_the_error(runs):
    run = runs[_LOCAL_DAG_ID]

    assert run.xcom("missing_backend") == "NoStorageBackendError"
    assert "sftp://" in run.log("missing_backend", until="sftp://")


def test_a_missing_file_does_not_exist_and_cannot_be_read(runs):
    run = runs[_LOCAL_DAG_ID]

    assert run.xcom("missing_file") == "StorageNotFoundError"
    assert "missing: exists=false readText=StorageNotFoundError" in run.log("missing_file", until="missing:")


# Memory and S3.


def test_a_memory_path_is_shared_between_its_writes_and_reads(runs):
    run = runs[_S3_DAG_ID]

    assert run.xcom("memory_roundtrip") is True
    assert "memory: hello size=5 listing=[a.txt]" in run.log("memory_roundtrip", until="memory:")


def test_a_written_s3_object_is_in_moto(runs, s3):
    run = runs[_S3_DAG_ID]
    key = f"object-storage/{run.run_id}/report.json"

    assert run.xcom("s3_write") == _envelope(f"s3://aws_default@demo/{key}", "aws_default")
    assert json.loads(_object_body(s3, key)) == {"rows": 3, "source": "typescript"}


def test_a_task_reads_the_s3_object_the_task_before_it_wrote(runs):
    run = runs[_S3_DAG_ID]

    assert run.xcom("s3_read") == {
        "body": '{"rows":3,"source":"typescript"}',
        "size": 32,
        "listing": ["report.json"],
    }
    assert '"rows":3' in run.log("s3_read", until="listing=")


def test_s3_copy_and_move_leave_the_original_and_the_moved_object(runs, s3):
    run = runs[_S3_DAG_ID]
    prefix = f"object-storage/{run.run_id}/"

    assert run.xcom("s3_copy_move") == ["moved.json", "report.json"]
    assert _object_keys(s3, prefix) == [f"{prefix}moved.json", f"{prefix}report.json"]


def test_a_missing_s3_object_reports_not_found(runs):
    run = runs[_S3_DAG_ID]

    assert run.xcom("s3_missing") == "NotFound"
    assert "missing: exists=false readText=NotFound" in run.log("s3_missing", until="missing:")


def test_a_large_object_streams_through_bounded_memory(runs):
    large = runs[_S3_DAG_ID].xcom("s3_stream_large")

    assert large["bytes"] == 64 * _MIB
    assert large["sameContent"] is True
    assert large["peakRssMb"] < 400


def test_an_s3_connection_the_backend_cannot_map_names_the_field(runs):
    message = runs[_S3_DAG_ID].xcom("s3_bad_conn_field")

    assert message == (
        'Connection "aws_saml" sets "assume_role_method" to "saml", '
        'but the s3 storage backend only supports "assume_role"'
    )


def test_the_checking_task_sets_its_variable_once_the_results_match(client, runs):
    assert runs[_S3_DAG_ID].states["record_checks"] == "success"
    assert _variable(client, _S3_CHECKS_VARIABLE) == "ok"


# GCS and Azure backends.


def test_the_storage_package_serves_s3_memory_gcs_and_azure(runs):
    assert runs[_SERVICES_DAG_ID].xcom("list_services") == [
        "s3",
        "s3a",
        "s3n",
        "memory",
        "gs",
        "gcs",
        "abfs",
        "abfss",
    ]


def test_gs_and_abfs_paths_keep_their_scheme_and_connection(runs):
    assert runs[_SERVICES_DAG_ID].xcom("service_paths") == {
        "gs": _envelope("gs://google_cloud_default@bucket/dir/x.txt", "google_cloud_default"),
        "abfs": _envelope("abfs://adls_default@files/dir/x.txt", "adls_default"),
        "abfss": _envelope("abfss://adls_default@files/dir/x.txt", "adls_default"),
    }


def test_an_unserved_scheme_lists_the_schemes_with_a_backend(runs):
    message = runs[_SERVICES_DAG_ID].xcom("unserved_scheme")

    assert message.startswith('NoStorageBackendError: No storage backend for "sftp://".')
    assert "Schemes with a backend: file, s3, s3a, s3n, memory, gs, gcs, abfs, abfss." in message


@pytest.mark.parametrize(
    ("task_id", "message"),
    [
        pytest.param(
            "gcs_bad_conn_field",
            'Connection "gcp_bad" sets "num_retries", which the gcs storage backend cannot use',
            id="gcs",
        ),
        pytest.param(
            "adls_bad_conn_field",
            'Connection "adls_bad" sets "connection_string", which the azdls storage backend cannot use',
            id="azdls",
        ),
        pytest.param(
            "abfs_wrong_connection_type",
            'Connection "aws_default" has type "aws"; the azdls storage backend accepts: adls, wasb',
            id="the wrong connection type",
        ),
    ],
)
def test_a_connection_a_backend_cannot_use_names_the_field_or_the_type(runs, task_id, message):
    assert runs[_SERVICES_DAG_ID].xcom(task_id) == f"StorageError: {message}"


def test_a_rejected_connection_does_not_leak_its_secret(runs):
    run = runs[_SERVICES_DAG_ID]

    assert _AZURE_SECRET not in str(run.xcom("adls_bad_conn_field"))
    assert _AZURE_SECRET not in run.log("adls_bad_conn_field", until="connection_string")


def test_the_service_checking_task_sets_its_variable_once_the_results_match(client, runs):
    assert runs[_SERVICES_DAG_ID].states["record_service_checks"] == "success"
    assert _variable(client, _SERVICES_CHECKS_VARIABLE) == "ok"


# A Python Dag with stub tasks.


def test_a_stub_task_reads_the_path_a_python_task_returned(runs):
    run = runs[_STUB_DAG_ID]

    assert run.xcom("python_make_path") == _envelope("file:///tmp/os-demo/x.txt", None)
    assert run.xcom("ts_read_path") == {
        "connId": None,
        "key": "tmp/os-demo/x.txt",
        "text": "file:///tmp/os-demo/x.txt",
    }
    log = run.log("ts_read_path", until="toString=")
    assert "connId=null key=tmp/os-demo/x.txt toString=file:///tmp/os-demo/x.txt" in log


def test_a_stub_task_takes_a_path_literal(runs):
    run = runs[_STUB_DAG_ID]

    assert run.xcom("ts_literal_path") == _envelope("s3://aws_default@demo/literal/child.txt", "aws_default")
    assert "literal connId=aws_default container=demo key=literal" in run.log(
        "ts_literal_path", until="key=literal"
    )


def test_a_python_task_reads_the_s3_object_a_stub_task_wrote(runs, s3):
    run = runs[_STUB_DAG_ID]
    key = "from-typescript/report.json"

    assert run.xcom("ts_make_path") == _envelope(f"s3://aws_default@demo/{key}", "aws_default")
    assert _object_body(s3, key) == '{"from":"typescript"}'
    log = run.log("py_check", until="body=")
    assert f"path=s3://aws_default@demo/{key} protocol=s3 conn_id=aws_default key={key}" in log
    assert 'body={"from":"typescript"}' in log


def test_a_python_task_reads_the_file_a_stub_task_wrote(runs):
    run = runs[_STUB_DAG_ID]

    assert run.xcom("ts_write_back") == _envelope("file:///tmp/os-demo/py/literal.txt", None)
    assert "written=file:///tmp/os-demo/py/literal.txt text=written by typescript" in run.log(
        "py_check", until="written="
    )


def test_python_decodes_the_gs_and_abfs_paths_a_stub_task_returned(runs):
    log = runs[_STUB_DAG_ID].log("py_check_services", until="abfss:")

    assert "gs: gs://google_cloud_default@bucket/dir/x.txt protocol=gs conn_id=google_cloud_default" in log
    assert "abfs: abfs://adls_default@files/dir/x.txt protocol=abfs conn_id=adls_default" in log
    assert "abfss: abfss://adls_default@files/dir/x.txt protocol=abfss conn_id=adls_default" in log
