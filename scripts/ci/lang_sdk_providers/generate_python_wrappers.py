#!/usr/bin/env python3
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
r"""
Generate the Python wrapper of a provider that a language SDK implements.

The SDK that implements the provider writes an ``operator-spec.json``. This script turns it into Python
classes that only describe the operators, so a Python Dag can use them. Each class subclasses
``LangSdkProviderOperator``, keeps its arguments as attributes and runs nothing in Python. The spec follows
``airflow-core/src/airflow/lang_sdk_provider_operators.schema.json``.

Every operator is named ``airflow.providers.<lang>.<name>.<module>.<Class>``. The class is written to
``<providers-dir>/<lang>/<name>/src/<module path>.py``::

    python3 scripts/ci/lang_sdk_providers/generate_python_wrappers.py --spec ts-sdk/providers/amazon/operator-spec.json

The package files around the modules, such as ``__init__.py`` and ``pyproject.toml``, are written by hand.
``--check`` writes nothing and fails when a wrapper is out of date.
"""

from __future__ import annotations

import argparse
import json
import keyword
import sys
from pathlib import Path
from typing import Any

SUPPORTED_SPEC_MAJOR = "1"
REPO_ROOT = Path(__file__).resolve().parents[3]
PROVIDERS_DIR = REPO_ROOT / "providers"
SCHEMA_PATH = REPO_ROOT / "airflow-core" / "src" / "airflow" / "lang_sdk_provider_operators.schema.json"
SCRIPT = "scripts/ci/lang_sdk_providers/generate_python_wrappers.py"

LICENSE = """\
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

LINE_LENGTH = 110
INDENT = "    "
RESERVED_ARGUMENTS = frozenset({"self", "kwargs", "task_id"})
_PRIMITIVES = {"string": "str", "integer": "int", "number": "float", "boolean": "bool", "null": "None"}

Schema = dict[str, Any]


class UnsupportedSpecError(ValueError):
    """The spec has something a Python wrapper cannot express."""


def quote(value: str) -> str:
    """Return *value* as a double-quoted Python string, the way ``ruff format`` writes it."""
    text = json.dumps(value, ensure_ascii=False)
    if '\\"' in text and "'" not in value and "\\" not in value:
        return "'" + text[1:-1].replace('\\"', '"') + "'"
    return text


def render_value(value: Any) -> str:
    """Render a default or an enum member of a spec as a Python literal."""
    if isinstance(value, str):
        return quote(value)
    return repr(value)


def join_types(options: list[str]) -> str:
    unique = list(dict.fromkeys(options))
    return "Any" if "Any" in unique else " | ".join(unique)


def render_type(schema: Schema, *, used: set[str], where: str) -> str:
    """
    Return the annotation of *schema*, and add the names it needs to *used*.

    *where* names the argument, for errors.
    """
    if "anyOf" in schema:
        return join_types([render_type(option, used=used, where=where) for option in schema["anyOf"]])
    if "enum" in schema:
        used.add("Literal")
        return f"Literal[{', '.join(render_value(member) for member in schema['enum'])}]"
    json_type = schema.get("type")
    if json_type is None:
        used.add("Any")
        return "Any"
    if isinstance(json_type, list):
        return join_types(
            [render_type({**schema, "type": name}, used=used, where=where) for name in json_type]
        )
    if json_type == "string" and schema.get("format") == "date-time":
        used.add("datetime")
        return "datetime"
    if json_type == "number" and schema.get("format") == "duration-seconds":
        used.add("timedelta")
        return "timedelta"
    if json_type in _PRIMITIVES:
        return _PRIMITIVES[json_type]
    if json_type == "array":
        if "prefixItems" in schema:
            members = [render_type(item, used=used, where=where) for item in schema["prefixItems"]]
            return f"tuple[{', '.join(members)}]"
        item = render_type(schema["items"], used=used, where=where) if "items" in schema else _any(used)
        return f"list[{item}]"
    if json_type == "object":
        values = schema.get("additionalProperties")
        value = render_type(values, used=used, where=where) if isinstance(values, dict) else _any(used)
        return f"dict[str, {value}]"
    raise UnsupportedSpecError(f"{where}: the type {json_type!r} is not supported in a Python wrapper")


def _any(used: set[str]) -> str:
    used.add("Any")
    return "Any"


def render_class_tuple(name: str, values: list[str]) -> list[str]:
    """Render ``name = (...)`` as a class attribute, one item to a line when it does not fit."""
    items = [quote(value) for value in values]
    inline = f"{INDENT}{name} = ({', '.join(items)}{',' if len(items) == 1 else ''})"
    if len(inline) <= LINE_LENGTH:
        return [inline]
    return [f"{INDENT}{name} = (", *(f"{INDENT * 2}{item}," for item in items), f"{INDENT})"]


def render_parameter(name: str, schema: Schema, *, required: bool, used: set[str], where: str) -> str:
    if not name.isidentifier() or keyword.iskeyword(name) or name in RESERVED_ARGUMENTS:
        raise UnsupportedSpecError(f"{where}: {name!r} cannot be an argument name of a Python wrapper")
    annotation = render_type(schema, used=used, where=f"{where}.{name}")
    if required:
        return f"{name}: {annotation}"
    default = schema.get("default")
    # A list is not a safe default, so the SDK applies the default of an argument that is left out.
    if default is not None and not isinstance(default, (list, dict)):
        return f"{name}: {annotation} = {render_value(default)}"
    if not accepts_none(schema):
        annotation += " | None"
    return f"{name}: {annotation} = None"


def accepts_none(schema: Schema) -> bool:
    if "anyOf" in schema:
        return any(accepts_none(option) for option in schema["anyOf"])
    if "enum" in schema:
        return None in schema["enum"]
    json_type = schema.get("type")
    return json_type is None or json_type == "null" or (isinstance(json_type, list) and "null" in json_type)


def render_class(class_name: str, operator: Schema, *, used: set[str]) -> str:
    where = class_name
    args = operator["args"]
    properties: dict[str, Schema] = args["properties"]
    required = set(args.get("required", []))
    # A template field that is not an argument has no attribute to render.
    template_fields = [field for field in operator["template_fields"] if field in properties]
    if not class_name.isidentifier() or keyword.iskeyword(class_name):
        raise UnsupportedSpecError(f"{where}: is not a valid Python class name")

    parameters = [
        render_parameter(name, schema, required=name in required, used=used, where=where)
        for name, schema in properties.items()
    ]
    lines = [
        f"class {class_name}(LangSdkProviderOperator):",
        f'{INDENT}"""The ``{class_name}`` operator, which a Lang SDK implements."""',
        "",
    ]
    lines += render_class_tuple("template_fields", template_fields)
    lines += render_class_tuple("operator_params", list(properties))
    if operator["is_sensor"]:
        lines.append(f"{INDENT}_is_sensor = True")
    if operator["can_skip_downstream"]:
        lines.append(f"{INDENT}inherits_from_skipmixin = True")
    for attribute in ("ui_color", "ui_fgcolor"):
        if attribute in operator:
            lines.append(f"{INDENT}{attribute} = {quote(operator[attribute])}")
    lines.append("")
    if parameters:
        lines += [f"{INDENT}def __init__(", f"{INDENT * 2}self,", f"{INDENT * 2}*,"]
        lines += [f"{INDENT * 2}{parameter}," for parameter in parameters]
        lines += [f"{INDENT * 2}**kwargs,", f"{INDENT}) -> None:"]
    else:
        lines.append(f"{INDENT}def __init__(self, **kwargs) -> None:")
    lines.append(f"{INDENT * 2}super().__init__(**kwargs)")
    lines += [f"{INDENT * 2}self.{name} = {name}" for name in properties]
    return "\n".join(lines) + "\n"


def split_class_path(class_path: str) -> tuple[str, str, str, str]:
    """Return the ``lang``, the ``name``, the module and the class name of an operator's class path."""
    parts = class_path.split(".")
    if parts[:2] != ["airflow", "providers"] or len(parts) < 6:
        raise UnsupportedSpecError(
            f"{class_path}: an operator of a Lang SDK provider is named "
            "airflow.providers.<lang>.<name>.<module>.<Class>"
        )
    return parts[2], parts[3], ".".join(parts[:-1]), parts[-1]


def render_module(classes: list[str], used: set[str], header: str) -> str:
    stdlib = []
    if temporal := [name for name in ("datetime", "timedelta") if name in used]:
        stdlib.append(f"from datetime import {', '.join(temporal)}")
    if typing_names := [name for name in ("Any", "Literal") if name in used]:
        stdlib.append(f"from typing import {', '.join(typing_names)}")
    groups = [
        ["from __future__ import annotations"],
        stdlib,
        ["from airflow.sdk import LangSdkProviderOperator"],
    ]
    imports = "\n\n".join("\n".join(group) for group in groups if group)
    return f"{LICENSE}\n{header}\n{imports}\n\n\n" + "\n\n".join(classes)


def build_modules(spec: Schema, spec_label: str) -> tuple[str, dict[str, str]]:
    """
    Return the ``<lang>/<name>`` directory of the provider and the text of each wrapper module.

    The modules are keyed by their path under the provider's ``src`` directory.
    """
    major = spec["spec_version"].split(".")[0]
    if major != SUPPORTED_SPEC_MAJOR:
        raise UnsupportedSpecError(
            f"The spec has version {spec['spec_version']}, and this generator reads version "
            f"{SUPPORTED_SPEC_MAJOR}.x"
        )
    providers: set[tuple[str, str]] = set()
    by_module: dict[str, list[tuple[str, Schema]]] = {}
    for class_path, operator in sorted(spec["operators"].items()):
        lang, name, module, class_name = split_class_path(class_path)
        providers.add((lang, name))
        by_module.setdefault(module, []).append((class_name, operator))
    if len(providers) != 1:
        found = ", ".join(sorted(f"{lang}.{name}" for lang, name in providers)) or "none"
        raise UnsupportedSpecError(f"A spec holds the operators of one provider, and this one has: {found}")
    ((lang, name),) = providers

    header = f"# Generated from {spec_label} by\n# {SCRIPT}. Do not edit by hand.\n"
    modules: dict[str, str] = {}
    for module, operators in by_module.items():
        used: set[str] = set()
        classes = [render_class(class_name, operator, used=used) for class_name, operator in operators]
        modules[module.replace(".", "/") + ".py"] = render_module(classes, used, header)
    return f"{lang}/{name}", modules


def validate_spec(spec: Schema) -> None:
    """Raise ``jsonschema.ValidationError`` when *spec* does not follow the spec schema."""
    import jsonschema

    jsonschema.validate(spec, json.loads(SCHEMA_PATH.read_text()))


def get_spec_label(spec_path: Path) -> str:
    try:
        return spec_path.resolve().relative_to(REPO_ROOT).as_posix()
    except ValueError:
        return spec_path.name


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument(
        "--spec",
        action="append",
        type=Path,
        required=True,
        help="The operator-spec.json of a provider that a language SDK implements. May be repeated.",
    )
    parser.add_argument(
        "--providers-dir",
        type=Path,
        default=PROVIDERS_DIR,
        help="Directory that holds the provider distributions, each at <lang>/<name>.",
    )
    parser.add_argument("--check", action="store_true", help="Fail when a wrapper is out of date.")
    args = parser.parse_args(argv)

    status = 0
    for spec_path in args.spec:
        spec = json.loads(spec_path.read_text())
        validate_spec(spec)
        try:
            provider, modules = build_modules(spec, get_spec_label(spec_path))
        except UnsupportedSpecError as exc:
            print(f"{spec_path}: {exc}", file=sys.stderr)
            return 1
        for relative_path, content in modules.items():
            path = args.providers_dir / provider / "src" / relative_path
            if path.is_file() and path.read_text() == content:
                continue
            if args.check:
                print(f"{path} is out of date. Re-run {SCRIPT} --spec {spec_path}", file=sys.stderr)
                status = 1
                continue
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
            print(f"wrote {path}", file=sys.stderr)
    return status


if __name__ == "__main__":
    sys.exit(main())
