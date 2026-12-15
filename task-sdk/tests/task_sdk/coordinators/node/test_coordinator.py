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

from __future__ import annotations

import json
import os
import pathlib
import sys
import textwrap
from unittest import mock
from unittest.mock import MagicMock, patch

import pytest
from task_sdk.coordinators.node._bundle_test_utils import (
    BUNDLE_NAME,
    mutate_byte,
    mutate_section,
    read_layout,
    write_bundle,
)
from uuid6 import uuid7

from airflow.sdk.api.datamodels._generated import BundleInfo, TaskInstance
from airflow.sdk.coordinators._subprocess import _PopenActivitySubprocess
from airflow.sdk.coordinators.node import _bundle_reader as _reader, _provider_runner
from airflow.sdk.coordinators.node._bundle_reader import _digest_cache
from airflow.sdk.coordinators.node.coordinator import NodeCoordinator, _Bundle, _NoDeclaringBundleError
from airflow.sdk.execution_time.coordinator import TaskLaunchError
from airflow.sdk.importers import reset_importer_registry

from tests_common.test_utils.config import conf_vars

SCHEMA_VERSION = "2026-06-16"


@pytest.fixture(autouse=True)
def clear_caches():
    _digest_cache.clear()
    _provider_runner._query_schema_version.cache_clear()


def _make_ti(dag_id: str = "test_dag", queue: str = "ts", task_id: str = "test_task") -> TaskInstance:
    return TaskInstance(
        id=uuid7(),
        dag_version_id=uuid7(),
        task_id=task_id,
        dag_id=dag_id,
        run_id="run_1",
        try_number=1,
        map_index=-1,
        queue=queue,
    )


class TestNodeCoordinatorAttributes:
    def test_default_kwargs(self):
        coordinator = NodeCoordinator()

        assert coordinator.node_executable == "node"
        assert coordinator.node_modules_path is None
        assert coordinator.task_startup_timeout == 10.0

    def test_custom_kwargs(self):
        coordinator = NodeCoordinator(
            node_executable="/opt/node/bin/node",
            node_modules_path="/opt/airflow/ts/node_modules",
            task_handler_bundle_name="ts-task-handlers",
            task_startup_timeout=30.0,
        )

        assert coordinator.node_executable == "/opt/node/bin/node"
        assert coordinator.node_modules_path == "/opt/airflow/ts/node_modules"
        assert coordinator.task_handler_bundle_name == "ts-task-handlers"
        assert coordinator.task_startup_timeout == 30.0

    def test_build_command_scans_passed_roots_in_colocated_mode(self, tmp_path):
        bundle = write_bundle(tmp_path, "test_dag")
        coordinator = NodeCoordinator()
        with coordinator._set_scan_roots([tmp_path]):
            command, schema_version = coordinator._build_execute_task_command(what=_make_ti())
        assert command == ["node", str(bundle)]
        assert schema_version == SCHEMA_VERSION


class TestNodeCoordinatorExecuteTaskCommand:
    def test_selects_bundle_by_dag_id(self, tmp_path):
        selected = write_bundle(tmp_path, "sales")
        coordinator = NodeCoordinator(node_executable="/opt/node/bin/node")

        with coordinator._set_scan_roots([tmp_path]):
            command, schema_version = coordinator._build_execute_task_command(what=_make_ti(dag_id="sales"))

        assert command == ["/opt/node/bin/node", str(selected)]
        assert schema_version == SCHEMA_VERSION

    def test_build_execute_task_command_returns_node_bundle_and_schema_version(self, tmp_path):
        bundle = write_bundle(tmp_path, "test_dag")
        coordinator = NodeCoordinator(node_executable="/opt/node/bin/node")

        with coordinator._set_scan_roots([tmp_path]):
            command, schema_version = coordinator._build_execute_task_command(what=_make_ti())

        assert command == ["/opt/node/bin/node", str(bundle)]
        assert schema_version == SCHEMA_VERSION


@pytest.fixture
def mock_client(make_ti_context):
    client = MagicMock()
    client.task_instances.start.return_value = make_ti_context()
    return client


@pytest.fixture
def node_coordinator_config():
    coordinators = {"ts": {"classpath": "airflow.sdk.coordinators.node.NodeCoordinator"}}
    reset_importer_registry()
    with conf_vars({("sdk", "coordinators"): json.dumps(coordinators)}):
        yield
    reset_importer_registry()


@pytest.fixture
def mock_start(tmp_path):
    """Replace the runtime start; the Dag bundle "dags-folder" resolves to *tmp_path*."""
    bundle = MagicMock(path=tmp_path, version="v1")
    bundle.name = "dags-folder"
    with (
        patch("airflow.sdk.coordinators._subprocess.initialize_pinned_bundle", return_value=bundle),
        patch("airflow.sdk.coordinators._subprocess.BundleVersionLock"),
        patch.object(_PopenActivitySubprocess, "start") as mock_start,
    ):
        mock_start.return_value.wait.return_value = 0
        yield mock_start


@pytest.mark.usefixtures("node_coordinator_config")
class TestNodeCoordinatorExecuteNativeDag:
    """With a NodeCoordinator configured, a task of a native TypeScript Dag runs the bundle of its Dag."""

    @pytest.fixture(autouse=True)
    def _bundles(self, tmp_path):
        write_bundle(tmp_path, "sales", name="a.min.mjs", schema_version="2026-06-16")
        write_bundle(tmp_path, "sales", name="b.min.mjs", schema_version="2026-10-30")

    def _execute(self, rel_path: str, client):
        return NodeCoordinator().execute_task(
            what=_make_ti(dag_id="sales"),
            dag_rel_path=rel_path,
            bundle_info=BundleInfo(name="dags-folder", version="v1"),
            client=client,
            subprocess_logs_to_stdout=False,
        )

    def test_runs_the_bundle_of_the_dag_and_not_the_first_bundle_by_path(
        self, mock_start, mock_client, tmp_path
    ):
        self._execute("b.min.mjs", mock_client)

        assert mock_start.call_args.kwargs["command"] == ["node", str(tmp_path / "b.min.mjs")]
        assert mock_start.call_args.kwargs["subprocess_schema_version"] == "2026-10-30"

    def test_fails_without_starting_node_for_a_bundle_that_fails_its_integrity_check(
        self, mock_start, mock_client, tmp_path
    ):
        mutate_section(tmp_path / "b.min.mjs", "code")

        with pytest.raises(TaskLaunchError, match="code SHA-256 mismatch"):
            self._execute("b.min.mjs", mock_client)

        mock_start.assert_not_called()


SDK_PACKAGE = "@apache-airflow/ts-sdk"
RUNNER_BIN = "airflow-ts-provider-runner"
RUNNER_SCHEMA_VERSION = "2026-10-30"


def _install_runner(
    node_modules: pathlib.Path,
    *,
    body: str | None = None,
    bin_entry: object = "./dist/provider-runner/main.py",
) -> pathlib.Path:
    """Install a fake SDK package whose runner is a Python script, started through ``sys.executable``."""
    package = node_modules / "@apache-airflow" / "ts-sdk"
    runner = package / "dist" / "provider-runner" / "main.py"
    runner.parent.mkdir(parents=True)
    if body is None:
        body = f"""
            import json
            print("provider import-time log")
            print("__AIRFLOW_METADATA__ " + json.dumps({{"supervisor_schema_version": "{RUNNER_SCHEMA_VERSION}"}}))
            """
    runner.write_text(textwrap.dedent(body))
    (package / "package.json").write_text(json.dumps({"name": SDK_PACKAGE, "bin": {RUNNER_BIN: bin_entry}}))
    return runner


class TestNodeCoordinatorProviderRunner:
    """A task no bundle declares runs in the provider runner once ``node_modules_path`` is set."""

    @pytest.fixture
    def node_modules(self, tmp_path):
        return tmp_path / "node_modules"

    @pytest.fixture
    def coordinator(self, node_modules):
        return NodeCoordinator(node_executable=sys.executable, node_modules_path=os.fspath(node_modules))

    def _build(self, coordinator, roots, **ti_kwargs):
        with coordinator._set_scan_roots(roots):
            return coordinator._build_execute_task_command(what=_make_ti(**ti_kwargs))

    def test_bundle_that_declares_the_task_wins(self, tmp_path, coordinator):
        bundle = write_bundle(tmp_path / "dags", "sales", tasks={"sales": ["extract"]})

        command, schema_version = self._build(
            coordinator, [tmp_path / "dags"], dag_id="sales", task_id="extract"
        )

        assert command == [sys.executable, str(bundle)]
        assert schema_version == SCHEMA_VERSION

    def test_runs_the_runner_when_no_bundle_declares_the_dag(self, tmp_path, node_modules, coordinator):
        runner = _install_runner(node_modules)
        write_bundle(tmp_path / "dags", "inventory")

        command, schema_version = self._build(coordinator, [tmp_path / "dags"], dag_id="sales")

        assert command == [sys.executable, str(runner), "--node-modules", str(node_modules)]
        assert schema_version == RUNNER_SCHEMA_VERSION

    def test_skips_a_bundle_that_declares_the_dag_but_not_the_task(self, tmp_path, node_modules, coordinator):
        runner = _install_runner(node_modules)
        write_bundle(tmp_path / "dags", "sales", tasks={"sales": ["extract"]})

        command, schema_version = self._build(
            coordinator, [tmp_path / "dags"], dag_id="sales", task_id="list_bucket"
        )

        assert command == [sys.executable, str(runner), "--node-modules", str(node_modules)]
        assert schema_version == RUNNER_SCHEMA_VERSION

    def test_prefers_a_later_bundle_that_declares_the_task_over_the_runner(
        self, tmp_path, node_modules, coordinator
    ):
        write_bundle(tmp_path / "first", "sales", tasks={"sales": ["extract"]})
        expected = write_bundle(tmp_path / "second", "sales", tasks={"sales": ["list_bucket"]})

        command, _ = self._build(
            coordinator, [tmp_path / "first", tmp_path / "second"], dag_id="sales", task_id="list_bucket"
        )

        assert command == [sys.executable, str(expected)]

    def test_does_not_look_for_the_runner_when_a_bundle_declares_the_task(self, tmp_path, coordinator):
        write_bundle(tmp_path / "dags", "sales")

        command, _ = self._build(coordinator, [tmp_path / "dags"], dag_id="sales")

        assert command[0] == sys.executable
        assert not (tmp_path / "node_modules").exists()

    def test_fails_when_a_bundle_fails_its_integrity_check_instead_of_running_the_runner(
        self, tmp_path, node_modules, coordinator
    ):
        _install_runner(node_modules)
        mutate_section(write_bundle(tmp_path / "dags", "sales"), "code")

        with pytest.raises(FileNotFoundError, match="code SHA-256 mismatch") as exc_info:
            self._build(coordinator, [tmp_path / "dags"], dag_id="sales")

        assert not isinstance(exc_info.value, _NoDeclaringBundleError)

    def test_fails_when_a_bundle_cannot_be_read_even_if_another_bundle_does_not_declare_the_task(
        self, tmp_path, node_modules, coordinator
    ):
        _install_runner(node_modules)
        (tmp_path / "dags").mkdir()
        (tmp_path / "dags" / "a-broken.min.mjs").write_bytes(b"not a bundle")
        write_bundle(tmp_path / "dags" / "b", "sales", tasks={"sales": ["extract"]})

        with pytest.raises(FileNotFoundError, match="a-broken.min.mjs") as exc_info:
            self._build(coordinator, [tmp_path / "dags"], dag_id="sales", task_id="list_bucket")

        assert not isinstance(exc_info.value, _NoDeclaringBundleError)

    def test_runs_the_runner_when_a_broken_bundle_is_skipped_for_a_later_one_that_declares_the_task(
        self, tmp_path, node_modules, coordinator
    ):
        _install_runner(node_modules)
        (tmp_path / "dags").mkdir()
        (tmp_path / "dags" / "a-broken.min.mjs").write_bytes(b"not a bundle")
        expected = write_bundle(tmp_path / "dags" / "b", "sales", tasks={"sales": ["list_bucket"]})

        command, _ = self._build(coordinator, [tmp_path / "dags"], dag_id="sales", task_id="list_bucket")

        assert command == [sys.executable, str(expected)]

    def test_without_node_modules_path_a_bundle_that_declares_only_the_dag_is_used(self, tmp_path):
        bundle = write_bundle(tmp_path, "sales", tasks={"sales": ["extract"]})

        command, schema_version = self._build(NodeCoordinator(), [tmp_path], dag_id="sales", task_id="other")

        assert command == ["node", str(bundle)]
        assert schema_version == SCHEMA_VERSION

    def test_without_node_modules_path_no_bundle_for_the_dag_asks_for_node_modules_path(self, tmp_path):
        write_bundle(tmp_path, "inventory")

        with pytest.raises(
            _NoDeclaringBundleError, match="Cannot find usable TypeScript bundle containing dag_id='sales'"
        ) as exc_info:
            self._build(NodeCoordinator(), [tmp_path], dag_id="sales")

        assert str(exc_info.value).endswith(
            "If the task of a Python Dag uses a TypeScript provider, "
            "set node_modules_path in the [sdk] coordinators kwargs."
        )

    def test_without_node_modules_path_an_unreadable_bundle_is_reported_without_the_hint(self, tmp_path):
        (tmp_path / "a-broken.min.mjs").write_bytes(b"not a bundle")

        with pytest.raises(FileNotFoundError, match="a-broken.min.mjs") as exc_info:
            self._build(NodeCoordinator(), [tmp_path], dag_id="sales")

        assert not isinstance(exc_info.value, _NoDeclaringBundleError)
        assert "[sdk] coordinators kwargs" not in str(exc_info.value)

    def test_reads_the_schema_version_once_per_runner_file(self, tmp_path, node_modules, coordinator):
        counter = tmp_path / "starts.txt"
        runner = _install_runner(
            node_modules,
            body=f"""
                import json
                with open({str(counter)!r}, "a") as starts:
                    starts.write("x")
                print("__AIRFLOW_METADATA__ " + json.dumps({{"supervisor_schema_version": "{RUNNER_SCHEMA_VERSION}"}}))
                """,
        )

        for _ in range(3):
            self._build(coordinator, [tmp_path / "dags"])
        assert counter.read_text() == "x"

        stat = runner.stat()
        os.utime(runner, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000))
        self._build(coordinator, [tmp_path / "dags"])
        assert counter.read_text() == "xx"

    def test_a_failed_schema_version_read_is_not_cached(self, tmp_path, node_modules, coordinator):
        runner = _install_runner(node_modules, body="raise SystemExit(3)")
        with pytest.raises(TaskLaunchError):
            self._build(coordinator, [tmp_path / "dags"])
        runner.write_text(
            'import json; print("__AIRFLOW_METADATA__ " + json.dumps({"supervisor_schema_version": "1"}))'
        )
        os.utime(runner, ns=(0, runner.stat().st_mtime_ns + 1_000_000))

        _, schema_version = self._build(coordinator, [tmp_path / "dags"])

        assert schema_version == "1"

    def test_missing_sdk_package_asks_to_install_it(self, tmp_path, node_modules, coordinator):
        with pytest.raises(TaskLaunchError, match=f"Install {SDK_PACKAGE} into {node_modules}") as exc_info:
            self._build(coordinator, [tmp_path / "dags"])

        assert exc_info.value.retryable is False

    def test_unreadable_package_json_asks_to_install_the_sdk(self, tmp_path, node_modules, coordinator):
        package = node_modules / "@apache-airflow" / "ts-sdk"
        package.mkdir(parents=True)
        (package / "package.json").write_text("{not json")

        with pytest.raises(
            TaskLaunchError, match=f"Cannot read .*package.json.*Install {SDK_PACKAGE}"
        ) as exc_info:
            self._build(coordinator, [tmp_path / "dags"])

        assert exc_info.value.retryable is False

    @pytest.mark.parametrize(
        "package_json",
        [
            {"name": SDK_PACKAGE},
            {"name": SDK_PACKAGE, "bin": "./dist/cli/main.js"},
            {"name": SDK_PACKAGE, "bin": {"airflow-ts-pack": "./dist/cli/main.js"}},
            {"name": SDK_PACKAGE, "bin": {RUNNER_BIN: ""}},
            [],
        ],
        ids=["no-bin", "single-bin", "no-runner-bin", "empty-runner-bin", "not-a-mapping"],
    )
    def test_sdk_without_a_provider_runner_bin_asks_for_a_newer_version(
        self, tmp_path, node_modules, coordinator, package_json
    ):
        package = node_modules / "@apache-airflow" / "ts-sdk"
        package.mkdir(parents=True)
        (package / "package.json").write_text(json.dumps(package_json))

        with pytest.raises(
            TaskLaunchError, match=f"declares no {RUNNER_BIN} bin.*ships the provider runner"
        ) as exc_info:
            self._build(coordinator, [tmp_path / "dags"])

        assert exc_info.value.retryable is False

    def test_missing_runner_file_asks_to_reinstall_the_sdk(self, tmp_path, node_modules, coordinator):
        _install_runner(node_modules, bin_entry="./dist/provider-runner/missing.js")

        with pytest.raises(
            TaskLaunchError, match=f"missing.js does not exist. Reinstall {SDK_PACKAGE}"
        ) as exc_info:
            self._build(coordinator, [tmp_path / "dags"])

        assert exc_info.value.retryable is False

    @pytest.mark.parametrize(
        ("body", "message"),
        [
            (
                "import sys; print('boom', file=sys.stderr); sys.exit(2)",
                "exited with code 2 on --airflow-metadata: boom",
            ),
            ("print('nothing useful')", "printed no --airflow-metadata output"),
            ("print('__AIRFLOW_METADATA__ {not json')", "printed invalid --airflow-metadata output"),
            ("print('__AIRFLOW_METADATA__ []')", "has no supervisor_schema_version"),
            (
                'print(\'__AIRFLOW_METADATA__ {"supervisor_schema_version": ""}\')',
                "has no supervisor_schema_version",
            ),
        ],
        ids=["exit-code", "no-sentinel", "invalid-json", "not-a-mapping", "empty-version"],
    )
    def test_a_runner_that_does_not_report_a_schema_version_fails_the_task(
        self, tmp_path, node_modules, coordinator, body, message
    ):
        _install_runner(node_modules, body=body)

        with pytest.raises(TaskLaunchError, match=message) as exc_info:
            self._build(coordinator, [tmp_path / "dags"])

        assert exc_info.value.retryable is False

    def test_a_runner_that_does_not_answer_in_time_fails_the_task_and_can_retry(self, tmp_path, node_modules):
        _install_runner(node_modules, body="import time; time.sleep(30)")
        coordinator = NodeCoordinator(
            node_executable=sys.executable,
            node_modules_path=os.fspath(node_modules),
            task_startup_timeout=0.5,
        )

        with pytest.raises(
            TaskLaunchError, match="did not answer --airflow-metadata within 0.5 seconds"
        ) as exc_info:
            self._build(coordinator, [tmp_path / "dags"])

        assert exc_info.value.retryable is True


@pytest.mark.usefixtures("node_coordinator_config")
class TestNodeCoordinatorExecuteProviderRunner:
    """The supervisor starts the runner for a task of a Python Dag that no bundle declares."""

    @pytest.fixture(autouse=True)
    def _bundles(self, tmp_path):
        write_bundle(tmp_path, "sales", tasks={"sales": ["extract"]})

    def _execute(self, coordinator, client, task_id):
        return coordinator.execute_task(
            what=_make_ti(dag_id="sales", task_id=task_id),
            dag_rel_path="dag.py",
            bundle_info=BundleInfo(name="dags-folder", version="v1"),
            client=client,
            subprocess_logs_to_stdout=False,
        )

    def test_starts_the_runner_for_a_task_no_bundle_declares(self, mock_start, mock_client, tmp_path):
        node_modules = tmp_path / "node_modules"
        runner = _install_runner(node_modules)
        coordinator = NodeCoordinator(
            node_executable=sys.executable, node_modules_path=os.fspath(node_modules)
        )

        self._execute(coordinator, mock_client, "list_bucket")

        assert mock_start.call_args.kwargs["command"] == [
            sys.executable,
            str(runner),
            "--node-modules",
            str(node_modules),
        ]
        assert mock_start.call_args.kwargs["subprocess_schema_version"] == RUNNER_SCHEMA_VERSION

    def test_starts_the_bundle_for_a_task_it_declares(self, mock_start, mock_client, tmp_path):
        coordinator = NodeCoordinator(node_modules_path=os.fspath(tmp_path / "node_modules"))

        self._execute(coordinator, mock_client, "extract")

        assert mock_start.call_args.kwargs["command"] == ["node", str(tmp_path / BUNDLE_NAME)]

    def test_fails_without_starting_the_runner_when_its_schema_version_is_unknown(
        self, mock_start, mock_client, tmp_path
    ):
        node_modules = tmp_path / "node_modules"
        _install_runner(
            node_modules,
            body="""
                import json
                print("__AIRFLOW_METADATA__ " + json.dumps({"supervisor_schema_version": "1999-01-01"}))
                """,
        )
        coordinator = NodeCoordinator(
            node_executable=sys.executable, node_modules_path=os.fspath(node_modules)
        )

        with pytest.raises(TaskLaunchError, match="supervisor schema version '1999-01-01'"):
            self._execute(coordinator, mock_client, "list_bucket")

        mock_start.assert_not_called()

    def test_fails_without_starting_node_when_the_sdk_is_not_installed(
        self, mock_start, mock_client, tmp_path
    ):
        coordinator = NodeCoordinator(node_modules_path=os.fspath(tmp_path / "node_modules"))

        with pytest.raises(TaskLaunchError, match=f"Install {SDK_PACKAGE} into"):
            self._execute(coordinator, mock_client, "list_bucket")

        mock_start.assert_not_called()


class TestNodeCoordinatorDagFileCommand:
    def test_runs_the_bundle_the_dag_was_parsed_from(self, tmp_path):
        bundle = write_bundle(tmp_path, "sales", schema_version="2026-10-30")
        coordinator = NodeCoordinator(node_executable="/opt/node/bin/node")

        command, schema_version = coordinator._build_dag_file_command(
            what=_make_ti(dag_id="sales"), path=bundle
        )

        assert command == ["/opt/node/bin/node", str(bundle)]
        assert schema_version == "2026-10-30"

    def test_leaves_it_to_the_runtime_to_report_a_dag_the_bundle_does_not_declare(self, tmp_path):
        bundle = write_bundle(tmp_path, "inventory")

        command, _ = NodeCoordinator()._build_dag_file_command(what=_make_ti(dag_id="sales"), path=bundle)

        assert command == ["node", str(bundle)]

    def test_tampered_bundle_raises(self, tmp_path):
        bundle = write_bundle(tmp_path, "sales")
        mutate_section(bundle, "code")

        with pytest.raises(ValueError, match="code SHA-256 mismatch"):
            NodeCoordinator()._build_dag_file_command(what=_make_ti(dag_id="sales"), path=bundle)


class TestNodeCoordinatorParseDagCommand:
    def test_returns_node_and_bundle_schema_version(self, tmp_path):
        bundle = write_bundle(tmp_path / "typescript", "native_dag")
        coordinator = NodeCoordinator(node_executable="/opt/node/bin/node")

        command, schema_version = coordinator._build_parse_dag_command(path=bundle)

        assert command == ["/opt/node/bin/node", str(bundle)]
        assert schema_version == SCHEMA_VERSION

    def test_tampered_bundle_raises(self, tmp_path):
        bundle = write_bundle(tmp_path, "native_dag")
        mutate_section(bundle, "code")

        with pytest.raises(ValueError, match="code SHA-256 mismatch"):
            NodeCoordinator()._build_parse_dag_command(path=bundle)


class TestBundleFind:
    @pytest.mark.parametrize(
        "name",
        ["tasks.mjs", "tasks.js", "tasks.min.js", "bundle.min.mjs.bak", "min.mjs.txt"],
        ids=["mjs", "js", "min-js", "suffixed", "embedded"],
    )
    def test_ignores_files_without_the_bundle_suffix(self, tmp_path, name):
        # Written as a real bundle, so only the name can exclude it.
        write_bundle(tmp_path, "sales", name=name)

        with pytest.raises(FileNotFoundError, match="dag_id='sales'") as exc_info:
            _Bundle.find([tmp_path], "sales")

        # Never opened, so it cannot appear among the rejected candidates.
        assert "rejected candidates" not in str(exc_info.value)

    def test_reports_unreadable_bundle(self, tmp_path, monkeypatch):
        write_bundle(tmp_path, "sales")
        original_open = pathlib.Path.open

        def raise_os_error(self, *args, **kwargs):
            if self.name == BUNDLE_NAME:
                raise PermissionError("denied")
            return original_open(self, *args, **kwargs)

        monkeypatch.setattr(pathlib.Path, "open", raise_os_error)

        with pytest.raises(FileNotFoundError, match="cannot read bundle.min.mjs"):
            _Bundle.find([tmp_path], "sales")

    def test_skips_root_when_bundle_probe_fails(self, tmp_path, monkeypatch):
        first = tmp_path / "first"
        second = tmp_path / "second"
        first.mkdir()
        second.mkdir()
        unstattable = write_bundle(first, "sales")
        expected = write_bundle(second, "sales")
        original_stat = pathlib.Path.stat

        def fail_first_probe(self, *args, **kwargs):
            if self == unstattable:
                raise PermissionError("denied")
            return original_stat(self, *args, **kwargs)

        monkeypatch.setattr(pathlib.Path, "stat", fail_first_probe)

        found = _Bundle.find([first, second], "sales")

        assert found.path == expected

    def test_finds_bundle_nested_below_a_root(self, tmp_path):
        expected = write_bundle(tmp_path / "team" / "sales", "sales")

        found = _Bundle.find([tmp_path], "sales")

        assert found.path == expected

    def test_selects_bundle_by_dag_id_within_one_root(self, tmp_path):
        write_bundle(tmp_path, "inventory", name="inventory.min.mjs")
        expected = write_bundle(tmp_path, "sales", name="sales.min.mjs")

        found = _Bundle.find([tmp_path], "sales")

        assert found.path == expected

    def test_orders_candidates_in_one_root_by_path(self, tmp_path):
        # Directory iteration order is filesystem-dependent, so sorted name decides the winner.
        expected = write_bundle(tmp_path, "sales", name="a.min.mjs")
        write_bundle(tmp_path, "sales", name="b.min.mjs")
        write_bundle(tmp_path / "nested", "sales")

        found = _Bundle.find([tmp_path], "sales")

        assert found.path == expected

    def test_survives_a_directory_symlink_loop(self, tmp_path):
        expected = write_bundle(tmp_path, "sales")
        loop = tmp_path / "loop"
        try:
            loop.symlink_to(tmp_path, target_is_directory=True)
        except (OSError, NotImplementedError):
            pytest.skip("filesystem does not support directory symlinks")

        found = _Bundle.find([tmp_path], "sales")

        assert found.path == expected

    def test_names_unrelated_min_mjs_file_among_rejected_candidates(self, tmp_path):
        stray = tmp_path / "vendor.min.mjs"
        stray.write_bytes(b"export {};\n")

        with pytest.raises(FileNotFoundError) as exc_info:
            _Bundle.find([tmp_path], "sales")

        message = str(exc_info.value)
        assert str(stray) in message
        assert "no airflow bundle layout" in message

    def test_selects_later_bundle_containing_requested_dag(self, tmp_path):
        first = tmp_path / "first"
        second = tmp_path / "second"
        first.mkdir()
        second.mkdir()
        write_bundle(first, "inventory")
        expected = write_bundle(second, "sales")

        found = _Bundle.find([first, second], "sales")

        assert found.path == expected

    def test_first_configured_match_wins_for_duplicate_dag(self, tmp_path):
        first = tmp_path / "first"
        second = tmp_path / "second"
        first.mkdir()
        second.mkdir()
        expected = write_bundle(first, "sales", code=b'console.log("first");\n')
        write_bundle(second, "sales", code=b'console.log("second");\n')

        found = _Bundle.find([first, second], "sales")

        assert found.path == expected

    @mock.patch("airflow.sdk.coordinators.node.coordinator.log.debug", autospec=True)
    def test_skips_corrupt_candidate_and_selects_later_match(self, log_debug, tmp_path):
        first = tmp_path / "first"
        second = tmp_path / "second"
        first.mkdir()
        second.mkdir()
        corrupt = write_bundle(first, "sales")
        layout = read_layout(corrupt)
        mutate_byte(corrupt, int(layout["code"]["start"], 16))  # type: ignore[index, call-overload]
        expected = write_bundle(second, "sales")

        found = _Bundle.find([first, second], "sales")

        assert found.path == expected
        rejected_log = next(
            call
            for call in log_debug.call_args_list
            if call.args == ("TypeScript bundle rejected; skipping",)
        )
        assert rejected_log.kwargs["exc_info"] is True

    def test_skips_deeply_nested_metadata_and_selects_later_match(self, tmp_path):
        first = tmp_path / "first"
        second = tmp_path / "second"
        first.mkdir()
        second.mkdir()
        deeply_nested_json = b'{"nested":' + (b"[" * 10_000) + b"0" + (b"]" * 10_000) + b"}"
        write_bundle(first, "sales", metadata_payload=deeply_nested_json)
        expected = write_bundle(second, "sales")

        found = _Bundle.find([first, second], "sales")

        assert found.path == expected

    def test_skips_layout_decoder_recursion_and_selects_later_match(self, tmp_path, monkeypatch):
        first = tmp_path / "first"
        second = tmp_path / "second"
        first.mkdir()
        second.mkdir()
        write_bundle(first, "sales")
        expected = write_bundle(second, "sales")
        original_loads = json.loads
        call_count = 0

        def recurse_once(payload):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise RecursionError("test recursion")
            return original_loads(payload)

        monkeypatch.setattr(_reader.json, "loads", recurse_once)

        found = _Bundle.find([first, second], "sales")

        assert found.path == expected

    def test_skips_matching_bundle_with_invalid_schema_version(self, tmp_path):
        first = tmp_path / "first"
        second = tmp_path / "second"
        first.mkdir()
        second.mkdir()
        write_bundle(first, "sales", schema_version="banana")
        expected = write_bundle(second, "sales")

        found = _Bundle.find([first, second], "sales")

        assert found.path == expected

    def test_selects_bundle_that_declares_the_task(self, tmp_path):
        write_bundle(tmp_path, "sales", name="a.min.mjs", tasks={"sales": ["extract"]})
        expected = write_bundle(tmp_path, "sales", name="b.min.mjs", tasks={"sales": ["extract", "load"]})

        found = _Bundle.find([tmp_path], "sales", "load")

        assert found.path == expected

    def test_task_check_does_not_apply_to_other_dags_of_the_bundle(self, tmp_path):
        write_bundle(tmp_path, "sales", "inventory", tasks={"sales": ["extract"], "inventory": ["count"]})

        with pytest.raises(FileNotFoundError, match="task_id='count'"):
            _Bundle.find([tmp_path], "sales", "count")

    def test_error_names_the_task_and_the_tasks_the_bundle_declares(self, tmp_path):
        bundle = write_bundle(tmp_path, "sales", tasks={"sales": ["load", "extract"]})

        with pytest.raises(FileNotFoundError) as exc_info:
            _Bundle.find([tmp_path], "sales", "report")

        message = str(exc_info.value)
        assert "dag_id='sales' and task_id='report'" in message
        assert f"{bundle}: verified bundle declares tasks=['extract', 'load']" in message

    def test_no_declaring_bundle_is_reported_with_its_own_error_type(self, tmp_path):
        write_bundle(tmp_path, "inventory")

        with pytest.raises(_NoDeclaringBundleError):
            _Bundle.find([tmp_path], "sales")
        with pytest.raises(_NoDeclaringBundleError):
            _Bundle.find([tmp_path], "inventory", "other")
        with pytest.raises(_NoDeclaringBundleError):
            _Bundle.find([tmp_path / "missing"], "sales")

    def test_unusable_candidate_is_reported_as_a_plain_file_not_found(self, tmp_path):
        (tmp_path / BUNDLE_NAME).write_bytes(b"export {};\n")

        with pytest.raises(FileNotFoundError) as exc_info:
            _Bundle.find([tmp_path], "sales")

        assert not isinstance(exc_info.value, _NoDeclaringBundleError)

    def test_error_names_dag_roots_and_rejected_candidates(self, tmp_path):
        first = tmp_path / "first"
        second = tmp_path / "second"
        first.mkdir()
        second.mkdir()
        (first / BUNDLE_NAME).write_bytes(b"export {};\n")
        write_bundle(second, "inventory")

        with pytest.raises(FileNotFoundError) as exc_info:
            _Bundle.find([first, second], "sales")

        message = str(exc_info.value)
        assert "dag_id='sales'" in message
        assert str(first) in message
        assert str(second) in message
        assert "rejected candidates" in message
        assert "verified bundle declares dag_ids=['inventory']" in message
        assert "matching bundles were rejected" not in message
