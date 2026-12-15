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

import copy
import datetime
import inspect
import json
import shutil
import subprocess
from typing import Any

import jsonschema
import pytest
from ci.lang_sdk_providers import (
    generate_operator_specs as spec_generator,
    generate_python_wrappers as generator,
)

PREFIX = "airflow.providers.ts.amazon.operators.s3"
STRING = {"type": "string"}


def make_spec(operators: dict[str, Any]) -> dict[str, Any]:
    return {"spec_version": "1.0", "package": "ts-amazon", "version": "1.0.0", "operators": operators}


def make_operator(
    properties: dict[str, Any], *, required: list[str] | None = None, **extra
) -> dict[str, Any]:
    args: dict[str, Any] = {"type": "object", "properties": properties}
    if required:
        args["required"] = required
    return {
        "is_sensor": False,
        "can_skip_downstream": False,
        "template_fields": [],
        "args": args,
        **extra,
    }


LIST_OPERATOR = make_operator(
    {
        "bucket": STRING,
        "prefix": {"type": "string", "default": ""},
        "aws_conn_id": {"type": ["string", "null"], "default": "aws_default"},
        "max_keys": {"type": ["integer", "null"]},
    },
    required=["bucket"],
    template_fields=["bucket", "prefix"],
)
SPEC = make_spec({f"{PREFIX}.S3ListOperator": LIST_OPERATOR})


def render(operator: dict[str, Any], name: str = "S3ListOperator") -> str:
    _, modules = generator.build_modules(make_spec({f"{PREFIX}.{name}": operator}), "spec.json")
    (text,) = modules.values()
    return text


def load_class(operator: dict[str, Any], name: str = "S3ListOperator") -> type:
    namespace: dict[str, Any] = {}
    exec(compile(render(operator, name), name, "exec"), namespace)
    return namespace[name]


@pytest.mark.parametrize(
    ("schema", "expected"),
    [
        pytest.param({"type": "string"}, "str", id="string"),
        pytest.param({"type": "integer"}, "int", id="integer"),
        pytest.param({"type": "number"}, "float", id="number"),
        pytest.param({"type": "boolean"}, "bool", id="boolean"),
        pytest.param({"type": "null"}, "None", id="null"),
        pytest.param({}, "Any", id="any"),
        pytest.param({"type": ["string", "null"]}, "str | None", id="optional"),
        pytest.param({"type": ["string", "integer", "null"]}, "str | int | None", id="union"),
        pytest.param({"type": "string", "format": "date-time"}, "datetime", id="datetime"),
        pytest.param(
            {"type": ["string", "null"], "format": "date-time"}, "datetime | None", id="datetime-or-none"
        ),
        pytest.param({"type": "number", "format": "duration-seconds"}, "timedelta", id="timedelta"),
        pytest.param({"type": "array"}, "list[Any]", id="array"),
        pytest.param({"type": "array", "items": STRING}, "list[str]", id="array-of-strings"),
        pytest.param(
            {"type": ["array", "null"], "items": {"type": "integer"}}, "list[int] | None", id="array-or-none"
        ),
        pytest.param(
            {"type": "array", "prefixItems": [STRING, {"type": "integer"}], "minItems": 2, "maxItems": 2},
            "tuple[str, int]",
            id="tuple",
        ),
        pytest.param({"type": "object"}, "dict[str, Any]", id="object"),
        pytest.param(
            {"type": "object", "properties": {"id": STRING}}, "dict[str, Any]", id="object-with-properties"
        ),
        pytest.param(
            {"type": "object", "additionalProperties": {"type": "integer"}},
            "dict[str, int]",
            id="object-of-ints",
        ),
        pytest.param({"type": "string", "enum": ["a", "b"]}, 'Literal["a", "b"]', id="enum"),
        pytest.param(
            {"type": ["string", "null"], "enum": ["a", None]}, 'Literal["a", None]', id="enum-or-none"
        ),
        pytest.param({"type": "integer", "enum": [1, 2]}, "Literal[1, 2]", id="integer-enum"),
        pytest.param(
            {"anyOf": [{"type": "array", "items": STRING}, {"type": "object"}, {"type": "null"}]},
            "list[str] | dict[str, Any] | None",
            id="any-of",
        ),
        pytest.param(
            {"anyOf": [STRING, {"type": "number", "format": "duration-seconds"}]},
            "str | timedelta",
            id="any-of-timedelta",
        ),
        pytest.param({"type": ["string", "string"]}, "str", id="duplicates-are-dropped"),
        pytest.param({"anyOf": [{"type": "string"}, {}]}, "Any", id="any-absorbs-the-union"),
    ],
)
def test_render_type(schema, expected):
    assert generator.render_type(schema, used=set(), where="x") == expected


def test_render_type_records_the_names_it_needs():
    used: set[str] = set()

    generator.render_type(
        {
            "anyOf": [
                {"type": "string", "format": "date-time"},
                {"type": "number", "format": "duration-seconds"},
            ]
        },
        used=used,
        where="x",
    )
    generator.render_type({"type": "string", "enum": ["a"]}, used=used, where="x")
    generator.render_type({"type": "array"}, used=used, where="x")

    assert used == {"datetime", "timedelta", "Literal", "Any"}


def test_render_type_rejects_a_type_it_does_not_know():
    with pytest.raises(generator.UnsupportedSpecError, match="'bytes' is not supported"):
        generator.render_type({"type": "bytes"}, used=set(), where="S3Op.data")


class TestRenderedClass:
    def test_writes_the_class_attributes_and_the_constructor(self):
        text = render(LIST_OPERATOR)

        assert "class S3ListOperator(LangSdkProviderOperator):" in text
        assert '"""The ``S3ListOperator`` operator, which a Lang SDK implements."""' in text
        assert '    template_fields = ("bucket", "prefix")\n' in text
        assert '    operator_params = ("bucket", "prefix", "aws_conn_id", "max_keys")\n' in text
        assert (
            "    def __init__(\n"
            "        self,\n"
            "        *,\n"
            "        bucket: str,\n"
            '        prefix: str = "",\n'
            '        aws_conn_id: str | None = "aws_default",\n'
            "        max_keys: int | None = None,\n"
            "        **kwargs,\n"
            "    ) -> None:\n"
            "        super().__init__(**kwargs)\n"
            "        self.bucket = bucket\n"
            "        self.prefix = prefix\n"
            "        self.aws_conn_id = aws_conn_id\n"
            "        self.max_keys = max_keys\n"
        ) in text

    def test_imports_only_what_the_annotations_use(self):
        text = render(LIST_OPERATOR)

        assert (
            "from __future__ import annotations\n\nfrom airflow.sdk import LangSdkProviderOperator\n" in text
        )
        assert "typing" not in text
        assert "datetime" not in text

    def test_imports_the_types_of_the_annotations(self):
        operator = make_operator(
            {
                "since": {"type": ["string", "null"], "format": "date-time"},
                "timeout": {"type": ["number", "null"], "format": "duration-seconds"},
                "mode": {"type": "string", "enum": ["a", "b"], "default": "a"},
                "options": {"type": ["object", "null"]},
            }
        )

        assert (
            "from __future__ import annotations\n\n"
            "from datetime import datetime, timedelta\n"
            "from typing import Any, Literal\n\n"
            "from airflow.sdk import LangSdkProviderOperator\n"
        ) in render(operator)

    def test_a_default_that_is_not_a_scalar_is_left_to_the_sdk(self):
        operator = make_operator(
            {
                "tags": {"type": "array", "items": STRING, "default": ["a"]},
                "flag": {"type": "boolean", "default": True},
            }
        )

        text = render(operator)

        assert "        tags: list[str] | None = None,\n" in text
        assert "        flag: bool = True,\n" in text

    def test_an_optional_argument_without_a_default_takes_none(self):
        operator = make_operator({"name": STRING, "kind": {"type": "string", "enum": ["a", "b"]}})

        text = render(operator)

        assert "        name: str | None = None,\n" in text
        assert '        kind: Literal["a", "b"] | None = None,\n' in text

    def test_a_required_argument_that_takes_null_has_no_default(self):
        operator = make_operator({"model": {"type": ["string", "null"]}}, required=["model"])

        assert "        model: str | None,\n" in render(operator)

    def test_an_operator_without_arguments_has_no_keyword_only_marker(self):
        text = render(make_operator({}))

        assert "    operator_params = ()\n" in text
        assert "    def __init__(self, **kwargs) -> None:\n" in text
        assert "*," not in text

    def test_writes_the_flags_and_colors_of_the_operator(self):
        operator = make_operator(
            {}, is_sensor=True, can_skip_downstream=True, ui_color="#ffd700", ui_fgcolor="#111111"
        )

        text = render(operator)

        assert "    _is_sensor = True\n" in text
        assert "    inherits_from_skipmixin = True\n" in text
        assert '    ui_color = "#ffd700"\n' in text
        assert '    ui_fgcolor = "#111111"\n' in text

    def test_leaves_out_the_flags_and_colors_the_operator_does_not_set(self):
        text = render(LIST_OPERATOR)

        assert "_is_sensor" not in text
        assert "inherits_from_skipmixin" not in text
        assert "ui_color" not in text

    def test_drops_a_template_field_that_is_not_an_argument(self):
        operator = make_operator({"bucket": STRING}, template_fields=["bucket", "region_name"])

        assert '    template_fields = ("bucket",)\n' in render(operator)

    def test_wraps_a_long_tuple_one_item_to_a_line(self):
        names = [f"argument_number_{index}" for index in range(8)]
        operator = make_operator({name: STRING for name in names}, template_fields=names)

        text = render(operator)

        assert (
            "    template_fields = (\n" + "".join(f'        "{name}",\n' for name in names) + "    )\n"
            in text
        )

    @pytest.mark.parametrize("name", ["class", "not-an-identifier", "self", "kwargs", "task_id"])
    def test_rejects_an_argument_name_python_cannot_take(self, name):
        with pytest.raises(generator.UnsupportedSpecError, match="cannot be an argument name"):
            render(make_operator({name: STRING}))

    def test_quotes_a_default_the_way_ruff_does(self):
        operator = make_operator(
            {"a": {"type": "string", "default": 'say "hi"'}, "b": {"type": "string", "default": "it's"}}
        )

        text = render(operator)

        assert "        a: str = 'say \"hi\"',\n" in text
        assert '        b: str = "it\'s",\n' in text


class TestGeneratedClass:
    def test_keeps_the_arguments_as_attributes(self):
        cls = load_class(LIST_OPERATOR)

        op = cls(task_id="list", bucket="b", max_keys=5)

        assert (op.bucket, op.prefix, op.aws_conn_id, op.max_keys) == ("b", "", "aws_default", 5)
        assert op.is_stub is True

    def test_requires_the_required_arguments_by_keyword(self):
        cls = load_class(LIST_OPERATOR)

        with pytest.raises(TypeError):
            cls(task_id="list")
        with pytest.raises(TypeError):
            cls("b", task_id="list")

    def test_operator_params_are_arguments_of_the_constructor_in_order(self):
        cls = load_class(LIST_OPERATOR)

        assert cls.operator_params == tuple(inspect.signature(cls.__init__).parameters)[1:-1]

    def test_serializes_its_arguments_as_bindings(self):
        from airflow.serialization.operator_kwargs import build_operator_kwargs

        cls = load_class(LIST_OPERATOR)

        assert build_operator_kwargs(cls(task_id="list", bucket="b", max_keys=5)) == [
            {"name": "bucket", "kind": "literal", "value": "b"},
            {"name": "max_keys", "kind": "literal", "value": 5},
        ]

    def test_carries_the_temporal_arguments_with_their_formats(self):
        from airflow.serialization.operator_kwargs import build_operator_kwargs

        cls = load_class(
            make_operator(
                {
                    "since": {"type": ["string", "null"], "format": "date-time"},
                    "timeout": {"type": ["number", "null"], "format": "duration-seconds"},
                }
            )
        )
        op = cls(
            task_id="t",
            since=datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
            timeout=datetime.timedelta(seconds=90),
        )

        entries = build_operator_kwargs(op)

        assert entries is not None
        assert [entry["value_schema"]["format"] for entry in entries] == ["date-time", "duration-seconds"]


class TestBuildModules:
    def test_names_the_provider_and_the_path_of_each_module(self):
        spec = make_spec(
            {
                f"{PREFIX}.S3ListOperator": LIST_OPERATOR,
                "airflow.providers.ts.amazon.sensors.s3.S3KeySensor": make_operator({}, is_sensor=True),
            }
        )

        provider, modules = generator.build_modules(spec, "ts-sdk/providers/amazon/operator-spec.json")

        assert provider == "ts/amazon"
        assert sorted(modules) == [
            "airflow/providers/ts/amazon/operators/s3.py",
            "airflow/providers/ts/amazon/sensors/s3.py",
        ]

    def test_writes_every_class_of_a_module_sorted_by_class_path(self):
        spec = make_spec(
            {f"{PREFIX}.S3PutOperator": make_operator({}), f"{PREFIX}.S3DeleteOperator": make_operator({})}
        )

        _, modules = generator.build_modules(spec, "spec.json")
        (text,) = modules.values()

        assert text.index("class S3DeleteOperator") < text.index("class S3PutOperator")

    def test_the_header_names_the_spec_and_the_script(self):
        _, modules = generator.build_modules(SPEC, "ts-sdk/providers/amazon/operator-spec.json")
        (text,) = modules.values()

        assert text.startswith("# Licensed to the Apache Software Foundation (ASF)")
        assert (
            "# Generated from ts-sdk/providers/amazon/operator-spec.json by\n"
            "# scripts/ci/lang_sdk_providers/generate_python_wrappers.py. Do not edit by hand.\n"
        ) in text

    def test_does_not_depend_on_the_order_of_the_spec(self):
        reversed_spec = make_spec(dict(reversed(list(SPEC["operators"].items()))))
        spec = make_spec(
            {f"{PREFIX}.S3PutOperator": make_operator({}), f"{PREFIX}.S3ListOperator": LIST_OPERATOR}
        )
        other = make_spec(dict(reversed(list(spec["operators"].items()))))

        assert generator.build_modules(SPEC, "s") == generator.build_modules(reversed_spec, "s")
        assert generator.build_modules(spec, "s") == generator.build_modules(other, "s")

    @pytest.mark.parametrize(
        "class_path",
        [
            "S3ListOperator",
            "amazon.S3ListOperator",
            "airflow.providers.ts.amazon.S3ListOperator",
        ],
    )
    def test_rejects_a_class_path_that_does_not_name_a_wrapper_class(self, class_path):
        spec = make_spec({class_path: make_operator({})})

        with pytest.raises(
            generator.UnsupportedSpecError, match=r"airflow.providers.<lang>.<name>.<module>.<Class>"
        ):
            generator.build_modules(spec, "s")

    def test_rejects_a_class_name_python_cannot_take(self):
        spec = make_spec({f"{PREFIX}.not-a-class": make_operator({})})

        with pytest.raises(
            generator.UnsupportedSpecError, match="not-a-class: is not a valid Python class name"
        ):
            generator.build_modules(spec, "s")

    def test_rejects_a_spec_of_two_providers(self):
        spec = make_spec(
            {
                f"{PREFIX}.S3ListOperator": make_operator({}),
                "airflow.providers.go.amazon.operators.s3.S3PutOperator": make_operator({}),
            }
        )

        with pytest.raises(generator.UnsupportedSpecError, match="one provider.*go.amazon, ts.amazon"):
            generator.build_modules(spec, "s")

    def test_rejects_a_spec_version_it_does_not_know(self):
        with pytest.raises(generator.UnsupportedSpecError, match="version 2.0"):
            generator.build_modules({**SPEC, "spec_version": "2.0"}, "s")

    def test_reads_a_newer_minor_version(self):
        generator.build_modules({**SPEC, "spec_version": "1.7"}, "s")


class TestMain:
    @pytest.fixture
    def spec_path(self, tmp_path):
        path = tmp_path / "operator-spec.json"
        path.write_text(json.dumps(SPEC))
        return path

    @pytest.fixture
    def wrapper_path(self, tmp_path):
        return (
            tmp_path / "providers" / "ts" / "amazon" / "src" / "airflow/providers/ts/amazon/operators/s3.py"
        )

    def test_writes_the_module_under_the_provider_directory(self, spec_path, wrapper_path, tmp_path):
        status = generator.main(["--spec", str(spec_path), "--providers-dir", str(tmp_path / "providers")])

        assert status == 0
        assert (
            wrapper_path.read_text()
            == generator.build_modules(SPEC, "operator-spec.json")[1][
                "airflow/providers/ts/amazon/operators/s3.py"
            ]
        )

    def test_check_passes_when_the_module_is_up_to_date(self, spec_path, tmp_path):
        args = ["--spec", str(spec_path), "--providers-dir", str(tmp_path / "providers")]
        generator.main(args)

        assert generator.main([*args, "--check"]) == 0

    def test_check_fails_and_writes_nothing_when_the_module_is_missing(
        self, spec_path, wrapper_path, tmp_path, capsys
    ):
        status = generator.main(
            ["--spec", str(spec_path), "--providers-dir", str(tmp_path / "providers"), "--check"]
        )

        assert status == 1
        assert not wrapper_path.exists()
        assert f"{wrapper_path} is out of date" in capsys.readouterr().err

    def test_check_fails_when_the_spec_changed(self, spec_path, tmp_path):
        args = ["--spec", str(spec_path), "--providers-dir", str(tmp_path / "providers")]
        generator.main(args)
        changed = copy.deepcopy(SPEC)
        changed["operators"][f"{PREFIX}.S3ListOperator"]["args"]["properties"]["delimiter"] = STRING
        spec_path.write_text(json.dumps(changed))

        assert generator.main([*args, "--check"]) == 1
        assert generator.main(args) == 0
        assert generator.main([*args, "--check"]) == 0

    def test_rejects_a_spec_that_breaks_the_schema(self, spec_path, tmp_path):
        broken = copy.deepcopy(SPEC)
        del broken["package"]
        spec_path.write_text(json.dumps(broken))

        with pytest.raises(jsonschema.ValidationError):
            generator.main(["--spec", str(spec_path), "--providers-dir", str(tmp_path / "providers")])

        assert not (tmp_path / "providers").exists()

    def test_reports_a_spec_it_cannot_express(self, spec_path, tmp_path, capsys):
        spec_path.write_text(json.dumps(make_spec({f"{PREFIX}.S3Op": make_operator({"class": STRING})})))

        assert generator.main(["--spec", str(spec_path), "--providers-dir", str(tmp_path / "providers")]) == 1
        assert "cannot be an argument name" in capsys.readouterr().err

    def test_generates_a_spec_after_spec_after_spec(self, spec_path, tmp_path):
        other = tmp_path / "other.json"
        other.write_text(
            json.dumps(make_spec({"airflow.providers.go.helm.operators.release.Install": make_operator({})}))
        )

        status = generator.main(
            ["--spec", str(spec_path), "--spec", str(other), "--providers-dir", str(tmp_path / "providers")]
        )

        assert status == 0
        assert (tmp_path / "providers/go/helm/src/airflow/providers/go/helm/operators/release.py").is_file()
        assert (tmp_path / "providers/ts/amazon/src/airflow/providers/ts/amazon/operators/s3.py").is_file()


@pytest.mark.skipif(shutil.which("ruff") is None, reason="ruff is not installed")
def test_output_is_stable_under_ruff_format_and_passes_ruff_check(tmp_path):
    operators = {
        f"{PREFIX}.S3ListOperator": LIST_OPERATOR,
        f"{PREFIX}.S3WaitSensor": make_operator(
            {
                "since": {"type": ["string", "null"], "format": "date-time"},
                "timeout": {"type": ["number", "null"], "format": "duration-seconds"},
                "mode": {"type": "string", "enum": ["a", "b"], "default": "a"},
                "tags": {"type": "array", "items": STRING, "default": ["a"]},
                "options": {
                    "anyOf": [{"type": "object"}, {"type": "array", "items": STRING}, {"type": "null"}]
                },
            },
            is_sensor=True,
            ui_color="#ffd700",
            template_fields=["tags"],
        ),
        f"{PREFIX}.S3NoArgumentOperator": make_operator({}),
    }
    _, modules = generator.build_modules(make_spec(operators), "spec.json")
    (path,) = modules
    module = tmp_path / path
    module.parent.mkdir(parents=True)
    module.write_text(modules[path])
    config = ["--config", str(generator.REPO_ROOT / "pyproject.toml")]

    subprocess.run(["ruff", "format", "--check", *config, str(module)], check=True, capture_output=True)
    subprocess.run(["ruff", "check", *config, str(module)], check=True, capture_output=True)


COMMITTED_SPECS = sorted(generator.PROVIDERS_DIR.glob(f"**/{spec_generator.SPEC_FILE_NAME}"))


def _remap_into_a_lang_sdk_namespace(spec: dict[str, Any]) -> dict[str, Any]:
    """Name the operators of a Python provider as a provider of a Lang SDK would name them."""
    operators = {
        class_path.replace("airflow.providers.", "airflow.providers.ts.", 1): operator
        for class_path, operator in spec["operators"].items()
    }
    return {**spec, "operators": operators}


@pytest.mark.parametrize("spec_path", COMMITTED_SPECS, ids=lambda path: path.parent.name)
def test_expresses_every_operator_of_a_committed_spec(spec_path):
    pytest.importorskip("airflow.sdk")
    from airflow.sdk import BaseOperator, LangSdkProviderOperator

    spec = _remap_into_a_lang_sdk_namespace(json.loads(spec_path.read_text()))
    task_options = {"task_id", *inspect.signature(BaseOperator.__init__).parameters}

    _, modules = generator.build_modules(spec, spec_path.name)

    classes = []
    for path, text in modules.items():
        namespace: dict[str, Any] = {}
        exec(compile(text, path, "exec"), namespace)
        classes += [
            value
            for value in namespace.values()
            if isinstance(value, type)
            and issubclass(value, LangSdkProviderOperator)
            and value is not LangSdkProviderOperator
        ]
    assert len(classes) == len(spec["operators"])
    for cls in classes:
        assert set(cls.operator_params) <= set(inspect.signature(cls.__init__).parameters), cls.__name__
        assert not set(cls.operator_params) & task_options, cls.__name__


TS_PROVIDER_SPECS = sorted((generator.REPO_ROOT / "ts-sdk" / "providers").glob("*/operator-spec.json"))


@pytest.mark.parametrize("spec_path", TS_PROVIDER_SPECS, ids=lambda path: path.parent.name)
def test_the_committed_wrappers_of_a_typescript_provider_match_its_spec(spec_path):
    assert generator.main(["--spec", str(spec_path), "--check"]) == 0
