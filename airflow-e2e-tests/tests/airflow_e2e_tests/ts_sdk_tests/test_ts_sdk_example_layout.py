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
Checks of the ts_sdk stack setup that call no Airflow API.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_example_layout.py -xvs

The example bundles, Python Dags and plugins reach the stack through ``stage_example_files``, so a feature
that adds a file to the example needs no change to the setup. These tests lay a fake example out in a
temporary directory and read back what ``_setup_ts_sdk_integration`` writes for the stack.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from unittest import mock

import pytest
import yaml

from airflow_e2e_tests import conftest as e2e_conftest
from airflow_e2e_tests.constants import MOCK_LLM_COMPOSE_PATH, MOTO_COMPOSE_PATH, TS_COMPOSE_PATH
from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient
from airflow_e2e_tests.e2e_test_utils.ts_sdk_example import MAIN_BUNDLE, MAIN_BUNDLE_AS, stage_example_files


def _write_example(root: Path, bundles: list[str]) -> Path:
    example = root / "example"
    (example / "dist").mkdir(parents=True)
    for name in bundles:
        (example / "dist" / name).write_text(f"// {name}\n")
    (example / "dist" / "notes.txt").write_text("not a bundle\n")
    (example / "dags").mkdir()
    (example / "dags" / "first_stub.py").write_text("# first\n")
    (example / "dags" / "second_stub.py").write_text("# second\n")
    (example / "dags" / "readme.md").write_text("not a Dag file\n")
    (example / "plugins" / "package" / "__pycache__").mkdir(parents=True)
    (example / "plugins" / "__pycache__").mkdir()
    (example / "plugins" / "single_plugin.py").write_text("# single\n")
    (example / "plugins" / "package" / "__init__.py").write_text("# package\n")
    (example / "plugins" / "package" / "__pycache__" / "x.pyc").write_text("compiled")
    (example / "plugins" / "__pycache__" / "y.pyc").write_text("compiled")
    return example


def _read_env(path: Path) -> dict[str, str]:
    env = {}
    for line in path.read_text().splitlines():
        key, _, value = line.partition("=")
        env[key] = value.strip("'")
    return env


def test_every_bundle_goes_to_the_handlers_and_the_native_dags_folder(tmp_path):
    example = _write_example(tmp_path, [MAIN_BUNDLE, "ai-approval.min.mjs", "assets.min.mjs"])
    stack = tmp_path / "stack"
    stack.mkdir()

    staged = stage_example_files(example, stack)

    expected = {MAIN_BUNDLE_AS, "ai-approval.min.mjs", "assets.min.mjs"}
    assert set(staged) == expected
    assert {p.name for p in (stack / "ts-bundles").glob("*.min.mjs")} == expected
    assert {p.name for p in (stack / "dags" / "typescript").glob("*.min.mjs")} == expected
    assert (stack / "ts-bundles" / MAIN_BUNDLE_AS).read_text() == f"// {MAIN_BUNDLE}\n"
    assert not (stack / "ts-bundles" / "notes.txt").exists()


def test_the_dag_processor_skips_the_handler_copies(tmp_path):
    example = _write_example(tmp_path, [MAIN_BUNDLE])
    stack = tmp_path / "stack"
    stack.mkdir()

    stage_example_files(example, stack)

    assert (stack / "ts-bundles" / ".airflowignore").read_text().split() == ["*.min.mjs"]
    assert not (stack / "dags" / "typescript" / ".airflowignore").exists()


def test_python_dags_and_plugins_are_copied_without_bytecode(tmp_path):
    example = _write_example(tmp_path, [MAIN_BUNDLE])
    stack = tmp_path / "stack"
    stack.mkdir()

    stage_example_files(example, stack)

    assert {p.name for p in (stack / "dags").glob("*.py")} == {"first_stub.py", "second_stub.py"}
    assert (stack / "plugins" / "single_plugin.py").read_text() == "# single\n"
    assert (stack / "plugins" / "package" / "__init__.py").read_text() == "# package\n"
    assert not list((stack / "plugins").rglob("__pycache__"))


def test_staging_keeps_what_the_stack_already_holds(tmp_path):
    example = _write_example(tmp_path, [MAIN_BUNDLE])
    stack = tmp_path / "stack"
    (stack / "dags").mkdir(parents=True)
    (stack / "plugins").mkdir()
    (stack / "dags" / "basic_dag.py").write_text("# basic\n")

    stage_example_files(example, stack)
    stage_example_files(example, stack)

    assert (stack / "dags" / "basic_dag.py").read_text() == "# basic\n"


def test_staging_fails_when_the_example_was_not_built(tmp_path):
    example = _write_example(tmp_path, ["assets.min.mjs"])

    with pytest.raises(FileNotFoundError, match="build the example"):
        stage_example_files(example, tmp_path / "stack")


def test_the_stack_runs_every_bundle_against_moto(tmp_path, monkeypatch):
    example = _write_example(tmp_path, [MAIN_BUNDLE, "assets.min.mjs"])
    stack = tmp_path / "stack"
    (stack / "dags").mkdir(parents=True)
    build = mock.create_autospec(e2e_conftest._build_ts_sdk_example_bundle)
    monkeypatch.setattr(e2e_conftest, "_build_ts_sdk_example_bundle", build)
    monkeypatch.setattr(e2e_conftest, "TS_SDK_EXAMPLE_PATH", example)
    monkeypatch.setenv("ENV_FILE_PATH", os.environ.get("ENV_FILE_PATH", ""))
    env_file = stack / ".env"

    e2e_conftest._setup_ts_sdk_integration(env_file, stack)

    assert build.call_args.kwargs["all_bundles"] is True
    assert (stack / "moto.yml").read_text() == MOTO_COMPOSE_PATH.read_text()
    assert (stack / "mock-llm.yml").read_text() == MOCK_LLM_COMPOSE_PATH.read_text()
    assert (stack / "providers-mount.yml").is_file()
    env = _read_env(env_file)
    kwargs = json.loads(env["AIRFLOW__SDK__COORDINATORS"])["ts"]["kwargs"]
    assert kwargs["node_modules_path"] == "/opt/airflow/node_modules"
    assert json.loads(env["AIRFLOW_CONN_AWS_DEFAULT"])["extra"]["endpoint_url"] == "http://moto:5000"
    assert json.loads(env["AIRFLOW_CONN_PYDANTICAI_DEFAULT"])["host"] == "http://mock-llm:8787"
    assert Path(env["TS_MOCK_LLM_SCRIPT_PATH"]).name == "mock-llm-job-server.mjs"
    assert "/opt/airflow-providers/ts-amazon" in env["_PIP_ADDITIONAL_REQUIREMENTS"].split()
    assert float(env["AIRFLOW__SENSORS__DEFAULT_TIMEOUT"]) > 0
    assert float(env["AIRFLOW__API__REGEXP_QUERY_TIMEOUT"]) > 0
    assert (stack / "ts-bundles" / "assets.min.mjs").is_file()


def test_the_stack_shares_a_folder_for_the_callback_marks(tmp_path, monkeypatch):
    example = _write_example(tmp_path, [MAIN_BUNDLE])
    stack = tmp_path / "stack"
    (stack / "dags").mkdir(parents=True)
    build = mock.create_autospec(e2e_conftest._build_ts_sdk_example_bundle)
    monkeypatch.setattr(e2e_conftest, "_build_ts_sdk_example_bundle", build)
    monkeypatch.setattr(e2e_conftest, "TS_SDK_EXAMPLE_PATH", example)
    monkeypatch.setenv("ENV_FILE_PATH", os.environ.get("ENV_FILE_PATH", ""))
    env_file = stack / ".env"

    e2e_conftest._setup_ts_sdk_integration(env_file, stack)

    assert (stack / "callback-marks").is_dir()
    assert _read_env(env_file)["CALLBACK_MARK_DIR"] == "/opt/airflow/callback-marks"


def test_the_dag_processor_and_the_worker_write_the_callback_marks_to_the_host_folder():
    services = yaml.safe_load(TS_COMPOSE_PATH.read_text())["services"]

    for service in ("airflow-dag-processor", "airflow-worker"):
        assert "./callback-marks:/opt/airflow/callback-marks" in services[service]["volumes"]


def test_the_mock_llm_service_is_not_in_the_compose_file_other_modes_share():
    ts_services = yaml.safe_load(TS_COMPOSE_PATH.read_text())["services"]
    mock_llm_services = yaml.safe_load(MOCK_LLM_COMPOSE_PATH.read_text())["services"]

    assert "mock-llm" not in ts_services
    assert "mock-llm" in mock_llm_services


class _FakeResponse:
    def __init__(self, body: dict | None = None, text: str = ""):
        self._body = body
        self.text = text
        self.content = b"x"

    def raise_for_status(self):
        pass

    def json(self):
        return self._body


def _client() -> AirflowClient:
    client = AirflowClient()
    client.token = "token"
    return client


def test_the_dag_run_result_is_the_last_line_the_wait_endpoint_streams():
    stream = '{"state": "running"}\n{"state": "success", "results": {"total": {"n": 16}}}\n\n'

    with mock.patch("requests.get", autospec=True, return_value=_FakeResponse(text=stream)) as get:
        result = _client().get_dag_run_result("some_dag", "run_1")

    assert result == {"state": "success", "results": {"total": {"n": 16}}}
    assert get.call_args.args[0].endswith("/dags/some_dag/dagRuns/run_1/wait")
    assert get.call_args.kwargs["params"] == {"interval": 1}


def test_import_errors_are_listed_across_pages():
    pages = [
        {"import_errors": [{"filename": "a.py"}, {"filename": "b.py"}], "total_entries": 3},
        {"import_errors": [{"filename": "c.py"}], "total_entries": 3},
    ]

    responses = [_FakeResponse(page) for page in pages]
    with mock.patch("requests.request", autospec=True, side_effect=responses) as request:
        errors = _client().list_import_errors()

    assert [e["filename"] for e in errors] == ["a.py", "b.py", "c.py"]
    assert [call.kwargs["params"]["offset"] for call in request.call_args_list] == [0, 2]


def test_asset_events_are_listed_across_pages_oldest_first():
    pages = [
        {"asset_events": [{"id": 1}, {"id": 2}], "total_entries": 3},
        {"asset_events": [{"id": 3}], "total_entries": 3},
    ]

    responses = [_FakeResponse(page) for page in pages]
    with mock.patch("requests.request", autospec=True, side_effect=responses) as request:
        events = _client().list_asset_events(source_run_id="run_1")

    assert [event["id"] for event in events] == [1, 2, 3]
    first, second = (call.kwargs["params"] for call in request.call_args_list)
    assert first == {"source_run_id": "run_1", "order_by": "timestamp", "limit": 100, "offset": 0}
    assert second["offset"] == 2


def test_an_asset_event_is_created_with_its_partition_key_and_extra():
    with mock.patch("requests.request", autospec=True, return_value=_FakeResponse({"id": 7})) as request:
        _client().create_asset_event(5, partition_key="2030-01-01T10", extra={"rows": 1})

    assert request.call_args.kwargs["method"] == "POST"
    assert request.call_args.kwargs["url"].endswith("/assets/events")
    assert request.call_args.kwargs["json"] == {
        "asset_id": 5,
        "partition_key": "2030-01-01T10",
        "extra": {"rows": 1},
    }


def test_dag_runs_are_listed_with_the_filters_given():
    with mock.patch(
        "requests.request", autospec=True, return_value=_FakeResponse({"dag_runs": []})
    ) as request:
        _client().list_dag_runs("some_dag", limit=10, order_by="-run_after")

    assert request.call_args.kwargs["url"].endswith("/dags/some_dag/dagRuns")
    assert request.call_args.kwargs["params"] == {"limit": 10, "order_by": "-run_after"}


def test_the_tries_of_a_task_instance_are_listed_with_their_reasons():
    body = {"task_instances": [{"try_number": 1, "state_reason": "rate limited"}], "total_entries": 1}

    with mock.patch("requests.request", autospec=True, return_value=_FakeResponse(body)) as request:
        tries = _client().get_task_instance_tries("some_dag", "run_1", "task_a")

    assert tries == [{"try_number": 1, "state_reason": "rate limited"}]
    assert request.call_args.kwargs["url"].endswith("/dags/some_dag/dagRuns/run_1/taskInstances/task_a/tries")
    assert request.call_args.kwargs["params"] == {"map_index": -1}


def test_the_deadlines_of_a_run_are_read_from_the_ui_route():
    body = {"deadlines": [{"alert_name": "sla", "callback_state": "success"}], "total_entries": 1}

    with mock.patch("requests.request", autospec=True, return_value=_FakeResponse(body)) as request:
        deadlines = _client().get_dag_run_deadlines("some_dag", "run_1")

    assert deadlines == [{"alert_name": "sla", "callback_state": "success"}]
    assert request.call_args.kwargs["url"].endswith("/ui/dags/some_dag/dagRuns/run_1/deadlines")


def test_the_deadline_alerts_of_a_dag_are_read_from_the_ui_route():
    body = {"deadline_alerts": [{"name": "sla", "interval": 5.0}], "total_entries": 1}

    with mock.patch("requests.request", autospec=True, return_value=_FakeResponse(body)) as request:
        alerts = _client().get_deadline_alerts("some_dag")

    assert alerts == [{"name": "sla", "interval": 5.0}]
    assert request.call_args.kwargs["url"].endswith("/ui/dags/some_dag/deadlineAlerts")


def test_the_log_of_a_callback_is_read_from_the_ui_route():
    body = {"content": [{"event": "callback: escalate"}]}

    with mock.patch("requests.request", autospec=True, return_value=_FakeResponse(body)) as request:
        log = _client().get_callback_logs("some_dag", "run_1", "callback-id")

    assert log == body
    assert request.call_args.kwargs["url"].endswith(
        "/ui/dags/some_dag/dagRuns/run_1/callbacks/callback-id/logs"
    )
