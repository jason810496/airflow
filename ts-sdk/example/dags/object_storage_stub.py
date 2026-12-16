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
A Python Dag that exchanges object storage paths with TypeScript stub tasks.

``ts_read_path`` reads the path ``python_make_path`` returns, ``ts_literal_path`` takes a path literal,
``ts_write_back`` writes a local file and ``ts_make_path`` writes an S3 object. ``py_check`` reads their
results as ``ObjectStoragePath`` and reads the file and the object back. The handlers are in
``src/features/object-storage.ts``.
"""

from __future__ import annotations

from airflow.sdk import ObjectStoragePath, dag, task


@task
def python_make_path() -> ObjectStoragePath:
    return ObjectStoragePath("file:///tmp/os-demo/x.txt")


@task.stub(queue="typescript")
def ts_read_path(path: ObjectStoragePath): ...


@task.stub(queue="typescript")
def ts_literal_path(path: ObjectStoragePath): ...


@task.stub(queue="typescript")
def ts_make_path(): ...


@task.stub(queue="typescript")
def ts_write_back(path: ObjectStoragePath): ...


@task.stub(queue="typescript")
def ts_service_paths(): ...


def _expect(actual, expected, what: str) -> None:
    if actual != expected:
        raise ValueError(f"{what}: expected {expected!r}, got {actual!r}")


def _expect_path(value, protocol: str, conn_id: str | None, key: str) -> None:
    _expect(type(value), ObjectStoragePath, "type")
    _expect((value.protocol, value.conn_id, value.key), (protocol, conn_id, key), str(value))


@task
def py_check_services(paths: dict):
    for name, protocol, conn_id in [
        ("gs", "gs", "google_cloud_default"),
        ("abfs", "abfs", "adls_default"),
        ("abfss", "abfss", "adls_default"),
    ]:
        _expect_path(paths[name], protocol, conn_id, "dir/x.txt")
        print(f"{name}: {paths[name]} protocol={protocol} conn_id={conn_id}")


@task
def py_check(read: dict, literal: ObjectStoragePath, made: ObjectStoragePath, written: ObjectStoragePath):
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    _expect(read, {"connId": None, "key": "tmp/os-demo/x.txt", "text": "file:///tmp/os-demo/x.txt"}, "read")
    _expect_path(literal, "s3", "aws_default", "literal/child.txt")
    _expect_path(made, "s3", "aws_default", "from-typescript/report.json")
    _expect_path(written, "file", None, "tmp/os-demo/py/literal.txt")
    _expect(written.read_text(), "written by typescript", "file TypeScript wrote")
    body = S3Hook(aws_conn_id=made.conn_id).read_key(made.key, made.container)
    _expect(body, '{"from":"typescript"}', "object TypeScript wrote")
    print(f"path={made} protocol={made.protocol} conn_id={made.conn_id} key={made.key} body={body}")
    print(f"written={written} text={written.read_text()}")


@dag(
    dag_id="ts_object_storage_stub",
    schedule=None,
    catchup=False,
    tags=["typescript", "example", "object-storage"],
)
def ts_object_storage_stub():
    read = ts_read_path(python_make_path())
    literal = ts_literal_path(ObjectStoragePath("s3://aws_default@demo/literal/"))
    made = ts_make_path()
    written = ts_write_back(ObjectStoragePath("file:///tmp/os-demo/py/literal.txt"))
    py_check(read, literal, made, written)
    py_check_services(ts_service_paths())


ts_object_storage_stub()
