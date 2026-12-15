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
"""Find the provider runner shipped by an installed ``@apache-airflow/ts-sdk`` and ask it for its schema version."""

from __future__ import annotations

import functools
import json
import os
import pathlib
import subprocess

from airflow.sdk.execution_time.coordinator import TaskLaunchError

_SDK_PACKAGE = "@apache-airflow/ts-sdk"
_RUNNER_BIN = "airflow-ts-provider-runner"
_METADATA_FLAG = "--airflow-metadata"
# Must agree with AIRFLOW_METADATA_SENTINEL in the TypeScript SDK.
_METADATA_SENTINEL = "__AIRFLOW_METADATA__ "
_MAX_STDERR_CHARS = 500


def find_provider_runner(node_modules_path: str) -> pathlib.Path:
    """
    Return the script behind the ``airflow-ts-provider-runner`` bin of the SDK installed in *node_modules_path*.

    :raises TaskLaunchError: when the SDK is not installed there, or the installed version ships no runner.
        Retrying cannot fix it.
    """
    package_dir = pathlib.Path(node_modules_path, "@apache-airflow", "ts-sdk")
    manifest = package_dir / "package.json"
    try:
        package = json.loads(manifest.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise TaskLaunchError(
            f"No bundle declares this task and {manifest} does not exist. "
            f"Install {_SDK_PACKAGE} into {node_modules_path}.",
            retryable=False,
        ) from None
    except (OSError, ValueError) as exc:
        raise TaskLaunchError(
            f"Cannot read {manifest}: {exc}. Install {_SDK_PACKAGE} into {node_modules_path}.",
            retryable=False,
        ) from exc

    bins = package.get("bin") if isinstance(package, dict) else None
    relative_path = bins.get(_RUNNER_BIN) if isinstance(bins, dict) else None
    if not isinstance(relative_path, str) or not relative_path:
        raise TaskLaunchError(
            f"{manifest} declares no {_RUNNER_BIN} bin. "
            f"Install a version of {_SDK_PACKAGE} that ships the provider runner into {node_modules_path}.",
            retryable=False,
        )
    runner = package_dir / relative_path
    if not runner.is_file():
        raise TaskLaunchError(
            f"The provider runner {runner} does not exist. Reinstall {_SDK_PACKAGE} into {node_modules_path}.",
            retryable=False,
        )
    return runner


def read_runner_schema_version(node_executable: str, runner: pathlib.Path, *, timeout: float) -> str:
    """
    Return the supervisor schema version *runner* speaks.

    The runner is started once per node binary, script and modification time in this process.

    :raises TaskLaunchError: when the runner does not answer with a schema version.
    """
    try:
        mtime_ns = runner.stat().st_mtime_ns
    except OSError as exc:
        raise TaskLaunchError(f"Cannot read the provider runner {runner}: {exc}", retryable=False) from exc
    return _query_schema_version(node_executable, os.fspath(runner), mtime_ns, timeout)


@functools.lru_cache(maxsize=16)
def _query_schema_version(node_executable: str, runner: str, mtime_ns: int, timeout: float) -> str:
    try:
        result = subprocess.run(
            [node_executable, runner, _METADATA_FLAG],
            capture_output=True,
            text=True,
            errors="replace",
            stdin=subprocess.DEVNULL,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired:
        raise TaskLaunchError(
            f"The provider runner {runner} did not answer {_METADATA_FLAG} within {timeout} seconds."
        ) from None
    if result.returncode != 0:
        raise TaskLaunchError(
            f"The provider runner {runner} exited with code {result.returncode} on {_METADATA_FLAG}: "
            f"{result.stderr.strip()[-_MAX_STDERR_CHARS:]}",
            retryable=False,
        )

    # Import-time logging of provider code may also reach stdout, so pick the sentinel line.
    line = next(
        (line for line in reversed(result.stdout.splitlines()) if line.startswith(_METADATA_SENTINEL)),
        None,
    )
    if line is None:
        raise TaskLaunchError(
            f"The provider runner {runner} printed no {_METADATA_FLAG} output.", retryable=False
        )
    try:
        metadata = json.loads(line[len(_METADATA_SENTINEL) :])
    except ValueError as exc:
        raise TaskLaunchError(
            f"The provider runner {runner} printed invalid {_METADATA_FLAG} output: {exc}", retryable=False
        ) from exc
    version = metadata.get("supervisor_schema_version") if isinstance(metadata, dict) else None
    if not isinstance(version, str) or not version:
        raise TaskLaunchError(
            f"The {_METADATA_FLAG} output of the provider runner {runner} has no supervisor_schema_version.",
            retryable=False,
        )
    return version
