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

import datetime
import enum
import importlib
import json
import subprocess
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal, TypedDict
from unittest import mock

import jsonschema
import pytest
import yaml
from ci.lang_sdk_providers import generate_operator_specs as generator

STRING = {"type": "string"}
DURATION = {"type": "number", "format": "duration-seconds"}


class Color(str, enum.Enum):
    RED = "red"
    BLUE = "blue"


class Opaque(enum.Enum):
    ONE = object()


class User(TypedDict):
    id: str
    name: str


@pytest.mark.parametrize(
    ("annotation", "expected"),
    [
        (str, STRING),
        (bool, {"type": "boolean"}),
        (int, {"type": "integer"}),
        (float, {"type": "number"}),
        (Any, {}),
        (str | None, {"type": ["string", "null"]}),
        (str | int | None, {"type": ["string", "integer", "null"]}),
        (list[str], {"type": "array", "items": STRING}),
        (list, {"type": "array"}),
        (list[Any], {"type": "array"}),
        (Sequence[int], {"type": "array", "items": {"type": "integer"}}),
        (list[str] | None, {"type": ["array", "null"], "items": STRING}),
        (tuple[str, ...], {"type": "array", "items": STRING}),
        (
            tuple[str, int],
            {
                "type": "array",
                "prefixItems": [STRING, {"type": "integer"}],
                "minItems": 2,
                "maxItems": 2,
            },
        ),
        (dict, {"type": "object"}),
        (dict[str, Any] | None, {"type": ["object", "null"]}),
        (Mapping[str, str], {"type": "object", "additionalProperties": STRING}),
        (Literal["a", "b"], {"type": "string", "enum": ["a", "b"]}),
        (Literal["a", 1], {"enum": ["a", 1]}),
        (Literal["a"] | None, {"type": ["string", "null"], "enum": ["a", None]}),
        (Color, {"type": "string", "enum": ["red", "blue"]}),
        (datetime.datetime, {"type": "string", "format": "date-time"}),
        (datetime.timedelta, DURATION),
        (datetime.timedelta | None, {**DURATION, "type": ["number", "null"]}),
        (
            User,
            {
                "type": "object",
                "properties": {"id": STRING, "name": STRING},
                "required": ["id", "name"],
            },
        ),
        # The plain JSON form wins over the temporal one a union also allows.
        (datetime.timedelta | float, {"type": "number"}),
        (datetime.datetime | str, STRING),
        (int | float, {"type": "number"}),
        (Literal["a"] | str, STRING),
        # Members JSON cannot carry are dropped from a union.
        (str | bytes, STRING),
        (str | Callable[[], str], STRING),
        # A union of shapes keeps each of them.
        (str | list[str], {"anyOf": [STRING, {"type": "array", "items": STRING}]}),
        (
            str | list[str] | None,
            {"anyOf": [STRING, {"type": "array", "items": STRING}, {"type": "null"}]},
        ),
    ],
)
def test_describe_type_maps_json_serializable_annotations(annotation, expected):
    assert generator.describe_type(annotation) == expected


@pytest.mark.parametrize(
    "annotation",
    [
        Callable[[], str],
        bytes,
        Opaque,
        dict[int, str],
        list[Callable],
        # A duration or a datetime inside a container has no per-argument encoding.
        list[datetime.timedelta],
        dict[str, datetime.datetime],
        datetime.datetime | datetime.timedelta,
    ],
)
def test_describe_type_rejects_annotations_json_cannot_carry(annotation):
    assert generator.describe_type(annotation) is None


class Base:
    def __init__(self, *, task_id: str, retries: int = 0):
        pass

    def execute(self):
        raise NotImplementedError


class Sender(Base):
    template_fields = ("subject", "body")
    ui_color = "#abc"

    def __init__(
        self,
        *,
        subject: str,
        options: list[str],
        retries: int = 5,
        body: str = "hello",
        timeout: datetime.timedelta | None = None,
        retry_limit: float = 1.5,
        callback: Callable[[], None] | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)


class FixedSender(Sender):
    inherits_from_skipmixin = True

    def __init__(self, *, urgent: bool = False, **kwargs):
        kwargs.setdefault("subject", "fixed")
        super().__init__(options=["yes", "no"], **kwargs)


class WatchingSender(Sender):
    _is_sensor = True
    ui_fgcolor = "#fff"


class NeedsCallable(Base):
    def __init__(self, *, python_callable: Callable[[], None], **kwargs):
        super().__init__(**kwargs)


def test_collect_constructor_params_follows_kwargs_down_to_the_base():
    params = generator.collect_constructor_params(FixedSender, Base)

    names = {param.name: (param.default, owner) for param, owner in params}
    # ``options`` is fixed by the subclass and ``subject`` gets a default from it.
    assert list(names) == [
        "urgent",
        "subject",
        "retries",
        "body",
        "timeout",
        "retry_limit",
        "callback",
    ]
    assert names["subject"] == (None, Sender)


def test_build_operator_spec_describes_arguments_and_class_attributes():
    result = generator.build_operator_spec(Sender, Base)

    assert result.skipped is None
    assert result.omitted == ["callback"]
    assert result.spec == {
        "is_sensor": False,
        "can_skip_downstream": False,
        "ui_color": "#abc",
        # Sorted, so the spec does not depend on how the class lists its fields.
        "template_fields": ["body", "subject"],
        "args": {
            "type": "object",
            "properties": {
                "subject": STRING,
                "options": {"type": "array", "items": STRING},
                # ``retries`` is a task option of the language SDK, not an operator argument.
                "body": {"type": "string", "default": "hello"},
                "timeout": {**DURATION, "type": ["number", "null"]},
                "retry_limit": {"type": "number", "default": 1.5},
            },
            "required": ["subject", "options"],
        },
    }


def test_build_operator_spec_marks_skip_capable_operators_and_sensors():
    skipping = generator.build_operator_spec(FixedSender, Base).spec
    sensor = generator.build_operator_spec(WatchingSender, Base).spec

    assert skipping["can_skip_downstream"] is True
    assert skipping["is_sensor"] is False
    assert sensor["is_sensor"] is True
    assert sensor["ui_fgcolor"] == "#fff"


def test_build_operator_spec_skips_an_operator_requiring_a_non_json_argument():
    result = generator.build_operator_spec(NeedsCallable, Base)

    assert result.spec is None
    assert (
        result.skipped == "required argument 'python_callable' (Callable[[], None]) is not JSON-serializable"
    )


def test_render_spec_writes_one_argument_per_line():
    spec = {
        "spec_version": "1.0",
        "package": "demo",
        "version": "1.0.0",
        "operators": {"demo.Sender": generator.build_operator_spec(Sender, Base).spec},
    }

    rendered = generator.render_spec(spec)

    assert json.loads(rendered) == spec
    assert rendered.endswith("}\n")
    assert '          "options": {"type": "array", "items": {"type": "string"}},\n' in rendered
    assert '      "template_fields": ["body", "subject"],\n' in rendered
    assert '        "required": ["subject", "options"]\n' in rendered


def test_parse_allow_list_splits_and_validates_provider_ids():
    assert generator.parse_allow_list(["standard,amazon", "common.ai"]) == ["amazon", "common.ai", "standard"]
    with pytest.raises(SystemExit, match="Unknown provider 'nope'"):
        generator.parse_allow_list(["nope"])


@mock.patch("ci.lang_sdk_providers.generate_operator_specs.subprocess.run", autospec=True)
def test_main_reads_each_provider_in_its_own_environment(mock_run, tmp_path):
    mock_run.return_value = subprocess.CompletedProcess(args=[], returncode=0)

    status = generator.main(["--allow-list", "common.ai", "--providers-dir", str(tmp_path), "--check"])

    assert status == 0
    assert mock_run.call_args.args[0] == [
        "uv",
        "run",
        "--frozen",
        "--project",
        str(generator.REPO_ROOT / "providers" / "common" / "ai"),
        "python",
        generator.__file__,
        "--no-uv",
        "--allow-list",
        "common.ai",
        "--providers-dir",
        str(tmp_path),
        "--check",
    ]


VALID_SPEC = {
    "spec_version": generator.SPEC_VERSION,
    "package": "apache-airflow-providers-standard",
    "version": "1.0.0",
    "operators": {},
}


@mock.patch("ci.lang_sdk_providers.generate_operator_specs.build_provider_spec", autospec=True)
def test_main_check_fails_on_an_out_of_date_spec(mock_build, tmp_path):
    mock_build.return_value = generator.ProviderResult(VALID_SPEC, {}, {})
    args = ["--no-uv", "--allow-list", "standard", "--providers-dir", str(tmp_path / "providers")]

    assert generator.main([*args, "--check"]) == 1
    assert generator.main(args) == 0
    assert (tmp_path / "providers" / "standard" / "operator-spec.json").is_file()
    assert generator.main([*args, "--check"]) == 0


@mock.patch("ci.lang_sdk_providers.generate_operator_specs.build_provider_spec", autospec=True)
def test_main_report_lists_what_was_left_out(mock_build, tmp_path, capsys):
    skipped = {"demo.Needs": "required argument 'python_callable' is not JSON-serializable"}
    mock_build.return_value = generator.ProviderResult(VALID_SPEC, skipped, {"demo.Sender": ["callback"]})

    generator.main(["--no-uv", "--allow-list", "standard", "--providers-dir", str(tmp_path), "--report"])

    err = capsys.readouterr().err
    assert "standard: 0 operators, 1 skipped" in err
    assert "skipped demo.Needs: required argument 'python_callable' is not JSON-serializable" in err
    assert "demo.Sender omits callback" in err


@mock.patch("ci.lang_sdk_providers.generate_operator_specs.build_provider_spec", autospec=True)
def test_main_rejects_a_spec_that_breaks_the_schema(mock_build, tmp_path):
    mock_build.return_value = generator.ProviderResult({**VALID_SPEC, "operators": {"NoModule": {}}}, {}, {})

    with pytest.raises(jsonschema.ValidationError):
        generator.main(["--no-uv", "--allow-list", "standard", "--providers-dir", str(tmp_path)])
    assert not (tmp_path / "standard").exists()


def _spec_with_args(args):
    operator = {"is_sensor": False, "can_skip_downstream": False, "template_fields": [], "args": args}
    return {**VALID_SPEC, "operators": {"demo.module.Operator": operator}}


@pytest.mark.parametrize(
    "args",
    [
        {"type": "string", "properties": {}},
        {"type": "object"},
        {"type": "object", "properties": {"name": {"type": "string", "pattern": "^a"}}},
        {"type": "object", "properties": {"name": {"type": "text"}}},
        {"type": "object", "properties": {"name": {"type": "string", "format": "uuid"}}},
    ],
)
def test_schema_rejects_arguments_a_language_sdk_does_not_map(args):
    with pytest.raises(jsonschema.ValidationError):
        generator.validate_spec(_spec_with_args(args))


def test_schema_accepts_every_shape_the_generator_writes():
    properties = {
        "name": {"type": ["string", "null"], "default": "a"},
        "when": {"type": "string", "format": "date-time"},
        "tags": {"type": ["array", "null"], "items": {"type": "string"}},
        "pair": {"type": "array", "prefixItems": [STRING, {"type": "integer"}], "minItems": 2, "maxItems": 2},
        "mode": {"type": ["string", "null"], "enum": ["a", None]},
        "user": {"type": "object", "properties": {"id": STRING}, "required": ["id"]},
        "either": {"anyOf": [STRING, {"type": "array", "items": STRING}]},
    }

    generator.validate_spec(
        _spec_with_args({"type": "object", "properties": properties, "required": ["name"]})
    )


COMMITTED_SPECS = sorted(generator.PROVIDERS_DIR.glob(f"**/{generator.SPEC_FILE_NAME}"))


def _provider_id(spec_path):
    return ".".join(spec_path.parent.relative_to(generator.PROVIDERS_DIR).parts)


def test_committed_specs_exist_for_the_providers_of_the_allow_list():
    assert {_provider_id(path) for path in COMMITTED_SPECS} >= {"amazon", "common.ai"}


@pytest.mark.parametrize("spec_path", COMMITTED_SPECS, ids=_provider_id)
def test_committed_spec_follows_the_schema_and_the_provider_version(spec_path):
    spec = json.loads(spec_path.read_text())
    info = yaml.safe_load((spec_path.parent / "provider.yaml").read_text())

    generator.validate_spec(spec)
    assert spec["package"] == info["package-name"]
    assert spec["version"] == info["versions"][0]
    assert spec_path.read_text() == generator.render_spec(spec)


@pytest.mark.parametrize("spec_path", COMMITTED_SPECS, ids=_provider_id)
def test_committed_spec_matches_the_class_attributes_of_an_installed_provider(spec_path):
    provider_module = f"airflow.providers.{_provider_id(spec_path)}"
    pytest.importorskip(provider_module)
    pytest.importorskip("airflow.sdk")
    spec = json.loads(spec_path.read_text())

    stale = []
    for class_path, operator in spec["operators"].items():
        module_name, class_name = class_path.rsplit(".", 1)
        try:
            cls = getattr(importlib.import_module(module_name), class_name)
        except ImportError:
            continue
        expected = (
            sorted(cls.template_fields),
            getattr(cls, "_is_sensor", False) is True,
            getattr(cls, "inherits_from_skipmixin", False) is True,
            getattr(cls, "ui_color", "#fff"),
        )
        actual = (
            operator["template_fields"],
            operator["is_sensor"],
            operator["can_skip_downstream"],
            operator.get("ui_color", "#fff"),
        )
        if expected != actual:
            stale.append(class_path)
    assert not stale, f"Re-run generate_operator_specs.py --allow-list {_provider_id(spec_path)}: {stale}"


@pytest.mark.parametrize("spec_path", COMMITTED_SPECS, ids=_provider_id)
def test_committed_spec_is_what_the_generator_writes_for_an_installed_provider(spec_path, capsys):
    pytest.importorskip(f"airflow.providers.{_provider_id(spec_path)}")
    pytest.importorskip("airflow.sdk")

    status = generator.main(["--allow-list", _provider_id(spec_path), "--no-uv", "--check"])

    assert status == 0, capsys.readouterr().err
