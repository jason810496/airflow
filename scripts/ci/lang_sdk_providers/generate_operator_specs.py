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
Generate the operator specs a language SDK builds its provider bindings from.

For each provider in ``--allow-list``, every operator and sensor that its ``provider.yaml`` lists is
imported and its constructor is read across the class hierarchy. The result is one file per provider,
``providers/<provider>/operator-spec.json``. It names each operator's Python class, its template fields and a
JSON Schema of the constructor arguments that JSON can carry. The file follows
``airflow-core/src/airflow/lang_sdk_provider_operators.schema.json``.

Each provider is read in its own environment, so the host needs no provider installed::

    python3 scripts/ci/lang_sdk_providers/generate_operator_specs.py --allow-list amazon,common.ai

``--no-uv`` reads the providers in the running interpreter instead, for an environment that already has
them, such as Breeze. ``--check`` writes nothing and fails when a spec is out of date. ``--report`` lists
the operators written and the ones skipped, with the reason.
"""

from __future__ import annotations

import argparse
import ast
import collections.abc
import datetime
import enum
import importlib
import inspect
import json
import math
import subprocess
import sys
import textwrap
import types
import typing
from pathlib import Path
from typing import Any, NamedTuple

SPEC_VERSION = "1.0"
REPO_ROOT = Path(__file__).resolve().parents[3]
PROVIDERS_DIR = REPO_ROOT / "providers"
SPEC_FILE_NAME = "operator-spec.json"
SCHEMA_PATH = REPO_ROOT / "airflow-core" / "src" / "airflow" / "lang_sdk_provider_operators.schema.json"

Schema = dict[str, Any]

DATE_TIME = "date-time"
DURATION_SECONDS = "duration-seconds"
_TEMPORAL_FORMATS = (DATE_TIME, DURATION_SECONDS)
_NULL: Schema = {"type": "null"}
_PRIMITIVES: dict[Any, str] = {str: "string", bool: "boolean", int: "integer", float: "number"}
_ARRAY_ORIGINS = (
    list,
    set,
    frozenset,
    collections.abc.Sequence,
    collections.abc.MutableSequence,
    collections.abc.Iterable,
    collections.abc.Collection,
    collections.abc.Set,
)
_OBJECT_ORIGINS = (dict, collections.abc.Mapping, collections.abc.MutableMapping)
_MAX_TYPE_DEPTH = 8


def describe_type(annotation: Any, *, _depth: int = 0) -> Schema | None:
    """
    Return the JSON Schema of *annotation*, or ``None`` when JSON cannot carry it.

    A union keeps the members JSON can carry, so ``str | Callable`` is a string. A duration or a datetime
    is only kept at the top of a type: a language SDK encodes those per argument, not per element.
    """
    if _depth > _MAX_TYPE_DEPTH:
        return {}
    if annotation is typing.Any or annotation is object or annotation is inspect.Parameter.empty:
        return {}
    if annotation is None or annotation is type(None):
        return dict(_NULL)
    if annotation in _PRIMITIVES:
        return {"type": _PRIMITIVES[annotation]}
    if isinstance(annotation, typing.NewType):
        return describe_type(annotation.__supertype__, _depth=_depth + 1)

    origin = typing.get_origin(annotation)
    args = typing.get_args(annotation)
    if origin is typing.Annotated:
        return describe_type(args[0], _depth=_depth + 1)
    if origin is typing.Union or origin is types.UnionType:
        return _describe_union(args, _depth)
    if origin is typing.Literal:
        return _describe_enum(list(args))
    if origin is tuple:
        return _describe_tuple(args, _depth)
    if origin in _ARRAY_ORIGINS:
        return _describe_array(args, _depth)
    if origin in _OBJECT_ORIGINS:
        return _describe_object(args, _depth)
    if annotation in _ARRAY_ORIGINS or annotation is tuple:
        return {"type": "array"}
    if annotation in _OBJECT_ORIGINS:
        return {"type": "object"}

    if _is_typed_dict(annotation):
        return _describe_typed_dict(annotation, _depth)
    if isinstance(annotation, type):
        if issubclass(annotation, datetime.datetime):
            return {"type": "string", "format": DATE_TIME}
        if issubclass(annotation, datetime.timedelta):
            return {"type": "number", "format": DURATION_SECONDS}
        # Only an enum whose members are their values can be given as that value.
        if issubclass(annotation, enum.Enum) and issubclass(annotation, (str, int)):
            return _describe_enum([member.value for member in annotation])
    return None


def _is_typed_dict(annotation: Any) -> bool:
    # ``typing.is_typeddict`` does not recognize a ``typing_extensions.TypedDict``.
    return (
        isinstance(annotation, type)
        and issubclass(annotation, dict)
        and hasattr(annotation, "__required_keys__")
    )


def _describe_enum(values: list[Any]) -> Schema | None:
    if not values or not all(value is None or isinstance(value, (str, int, bool)) for value in values):
        return None
    json_types = {_json_type(value) for value in values}
    schema: Schema = {"type": json_types.pop()} if len(json_types) == 1 else {}
    schema["enum"] = values
    return schema


def _json_type(value: Any) -> str:
    if value is None:
        return "null"
    return next(name for python_type, name in _PRIMITIVES.items() if isinstance(value, python_type))


def _describe_nested(annotation: Any, depth: int) -> Schema | None:
    schema = describe_type(annotation, _depth=depth + 1)
    return None if schema is None or _has_temporal(schema) else schema


def _describe_array(args: tuple[Any, ...], depth: int) -> Schema | None:
    items = _describe_nested(args[0], depth) if args else {}
    if items is None:
        return None
    return {"type": "array", "items": items} if items else {"type": "array"}


def _describe_tuple(args: tuple[Any, ...], depth: int) -> Schema | None:
    if len(args) == 2 and args[1] is Ellipsis:
        return _describe_array(args[:1], depth)
    items = [_describe_nested(arg, depth) for arg in args]
    if not items or any(item is None for item in items):
        return None
    return {"type": "array", "prefixItems": items, "minItems": len(items), "maxItems": len(items)}


def _describe_object(args: tuple[Any, ...], depth: int) -> Schema | None:
    if not args:
        return {"type": "object"}
    if args[0] is not str and args[0] is not typing.Any:
        return None
    values = _describe_nested(args[1], depth)
    if values is None:
        return None
    return {"type": "object", "additionalProperties": values} if values else {"type": "object"}


def _describe_typed_dict(annotation: Any, depth: int) -> Schema:
    try:
        hints = typing.get_type_hints(annotation)
    except Exception:
        return {"type": "object"}
    properties: dict[str, Schema] = {}
    for name, hint in hints.items():
        if (schema := _describe_nested(hint, depth)) is None:
            return {"type": "object"}
        properties[name] = schema
    result: Schema = {"type": "object", "properties": properties}
    if required := [name for name in properties if name in annotation.__required_keys__]:
        result["required"] = required
    return result


def _describe_union(args: tuple[Any, ...], depth: int) -> Schema | None:
    options: list[Schema] = []
    for arg in args:
        if (schema := describe_type(arg, _depth=depth + 1)) is None:
            continue
        for option in _split_union(schema):
            if option not in options:
                options.append(option)
    return _merge_options(options)


def _split_union(schema: Schema) -> list[Schema]:
    if "anyOf" in schema:
        return schema["anyOf"]
    if set(schema) == {"type"} and isinstance(schema["type"], list):
        return [{"type": name} for name in schema["type"]]
    return [schema]


def _is_plain(option: Schema, *names: str) -> bool:
    return set(option) == {"type"} and option["type"] in names


def _merge_options(options: list[Schema]) -> Schema | None:
    if not options:
        return None
    if any(not option for option in options):
        return {}
    plain_numbers = any(_is_plain(option, "number", "integer") for option in options)
    plain_strings = any(_is_plain(option, "string") for option in options)
    plain_types = {option["type"] for option in options if set(option) == {"type"}}
    kept: list[Schema] = []
    for option in options:
        # A number already carries a duration, a string a datetime, and a plain type its own enum.
        if plain_numbers and option.get("format") == DURATION_SECONDS:
            continue
        if plain_strings and option.get("format") == DATE_TIME:
            continue
        if "enum" in option and option.get("type") in plain_types:
            continue
        kept.append(option)
    if any(_is_plain(option, "number") for option in kept):
        kept = [option for option in kept if not _is_plain(option, "integer")]
    if len([option for option in kept if option.get("format")]) > 1:
        return None
    if len(kept) == 1:
        return kept[0]

    non_null = [option for option in kept if option != _NULL]
    has_null = len(non_null) < len(kept)
    if has_null and len(non_null) == 1 and isinstance(non_null[0].get("type"), str):
        schema = {**non_null[0], "type": [non_null[0]["type"], "null"]}
        if "enum" in schema and None not in schema["enum"]:
            schema["enum"] = [*schema["enum"], None]
        return schema
    members = [*non_null, *([dict(_NULL)] if has_null else [])]
    if all(set(member) == {"type"} and isinstance(member["type"], str) for member in members):
        return {"type": [member["type"] for member in members]}
    return {"anyOf": members}


def _has_temporal(schema: Schema) -> bool:
    if schema.get("format") in _TEMPORAL_FORMATS:
        return True
    children: list[Any] = [*schema.get("anyOf", []), *schema.get("prefixItems", [])]
    children += schema.get("properties", {}).values()
    children += [
        schema[key] for key in ("items", "additionalProperties") if isinstance(schema.get(key), dict)
    ]
    return any(_has_temporal(child) for child in children)


def build_annotation_namespace(module: types.ModuleType) -> dict[str, Any]:
    """
    Return the names an annotation of *module* may use, including its ``TYPE_CHECKING`` imports.

    Provider modules postpone annotations and import many of their types only for type checkers, so
    those imports are run here. One that fails leaves its names out, which marks the arguments that
    use them as not expressible.
    """
    namespace: dict[str, Any] = {**vars(typing), **vars(module)}
    try:
        tree = ast.parse(inspect.getsource(module))
    except (OSError, TypeError, SyntaxError):
        return namespace
    for node in tree.body:
        if not isinstance(node, ast.If) or "TYPE_CHECKING" not in ast.unparse(node.test):
            continue
        for statement in node.body:
            if isinstance(statement, (ast.Import, ast.ImportFrom)):
                code = compile(ast.Module([statement], []), getattr(module, "__file__", "<module>"), "exec")
                try:
                    exec(code, namespace)
                except Exception:
                    continue
    return namespace


def resolve_annotation(annotation: Any, namespace: dict[str, Any]) -> Any:
    """Evaluate a postponed *annotation*; return ``NotImplemented`` when it cannot be resolved."""
    if not isinstance(annotation, str):
        return annotation
    try:
        return eval(annotation, namespace)
    except Exception:
        return NotImplemented


def read_super_init_overrides(klass: type) -> tuple[set[str], set[str]]:
    """
    Return the inherited arguments *klass* fixes, and the ones it supplies a default for.

    ``super().__init__(options=[...], **kwargs)`` fixes ``options``: passing it again raises. An
    assignment into ``kwargs`` before that call gives an inherited required argument a default.
    """
    try:
        tree = ast.parse(textwrap.dedent(inspect.getsource(vars(klass)["__init__"])))
    except (OSError, TypeError, SyntaxError):
        return set(), set()
    own = set(inspect.signature(vars(klass)["__init__"]).parameters)
    fixed: set[str] = set()
    defaulted: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            target = ast.unparse(node.func)
            if target == "super().__init__":
                fixed.update(kw.arg for kw in node.keywords if kw.arg and kw.arg not in own)
            elif target == "kwargs.setdefault" and node.args and isinstance(node.args[0], ast.Constant):
                defaulted.add(str(node.args[0].value))
        elif isinstance(node, ast.Subscript) and isinstance(node.ctx, ast.Store):
            if ast.unparse(node.value) == "kwargs" and isinstance(node.slice, ast.Constant):
                defaulted.add(str(node.slice.value))
    return fixed, defaulted


def collect_constructor_params(cls: type, base: type) -> list[tuple[inspect.Parameter, type]]:
    """
    Return the keyword arguments *cls* takes, with the class that declares each, down to *base*.

    A constructor that forwards ``**kwargs`` passes them to the next class, so the walk continues
    there. The arguments of *base* and of the classes it inherits from are left out.
    """
    params: dict[str, tuple[inspect.Parameter, type]] = {}
    fixed: set[str] = set()
    defaulted: set[str] = set()
    for klass in cls.__mro__:
        # *base* takes no arguments for the classes after it, so the chain of ``**kwargs`` ends there.
        if klass is base:
            break
        if "__init__" not in vars(klass):
            continue
        signature = inspect.signature(vars(klass)["__init__"])
        for name, param in list(signature.parameters.items())[1:]:
            if param.kind in (param.VAR_POSITIONAL, param.VAR_KEYWORD) or name in params or name in fixed:
                continue
            given_default = name in defaulted and param.default is param.empty
            params[name] = (param.replace(default=None) if given_default else param, klass)
        class_fixed, class_defaulted = read_super_init_overrides(klass)
        fixed |= class_fixed
        defaulted |= class_defaulted
        if not any(p.kind is p.VAR_KEYWORD for p in signature.parameters.values()):
            break
    return list(params.values())


def _to_json_default(value: Any) -> tuple[bool, Any]:
    if value is None or isinstance(value, (str, bool, int)):
        return True, value
    if isinstance(value, float):
        return math.isfinite(value), value
    if isinstance(value, (list, tuple)) and all(_to_json_default(item)[0] for item in value):
        return True, list(value)
    return False, None


class OperatorResult(NamedTuple):
    """What reading one operator class gave: its spec, or the reason it was skipped, and its omitted arguments."""

    spec: dict[str, Any] | None
    skipped: str | None
    omitted: list[str]


def build_operator_spec(cls: type, base: type) -> OperatorResult:
    """
    Describe one operator class.

    An optional argument that JSON cannot carry is left out and keeps its default. A required one makes the
    operator unusable from a language SDK, so the operator is skipped. The arguments of *base* and
    ``task_id`` are task options of the SDK, not operator arguments.
    """
    template_fields = sorted(getattr(cls, "template_fields", ()))
    task_options = {"task_id", *inspect.signature(base.__init__).parameters}  # type: ignore[misc]
    namespaces: dict[type, dict[str, Any]] = {}
    properties: dict[str, Schema] = {}
    required: list[str] = []
    omitted: list[str] = []
    for param, owner in collect_constructor_params(cls, base):
        if param.name in task_options:
            continue
        if owner not in namespaces:
            namespaces[owner] = build_annotation_namespace(sys.modules[owner.__module__])
        annotation = resolve_annotation(param.annotation, namespaces[owner])
        schema = None if annotation is NotImplemented else describe_type(annotation)
        is_required = param.default is param.empty
        # An argument that could only be given ``null`` has nothing left to set.
        if schema is None or schema == _NULL:
            if is_required:
                reason = f"required argument {param.name!r} ({param.annotation}) is not JSON-serializable"
                return OperatorResult(None, reason, omitted)
            omitted.append(param.name)
            continue
        if is_required:
            required.append(param.name)
        else:
            is_json, default = _to_json_default(param.default)
            if is_json and default is not None:
                schema = {**schema, "default": default}
        properties[param.name] = schema

    args: Schema = {"type": "object", "properties": properties}
    if required:
        args["required"] = required
    spec: dict[str, Any] = {
        "is_sensor": getattr(cls, "_is_sensor", False) is True,
        # The same class attribute Dag serialization reads; on other operators it is a property.
        "can_skip_downstream": getattr(cls, "inherits_from_skipmixin", False) is True,
    }
    if (ui_color := getattr(cls, "ui_color", "#fff")) != "#fff":
        spec["ui_color"] = ui_color
    if (ui_fgcolor := getattr(cls, "ui_fgcolor", "#000")) != "#000":
        spec["ui_fgcolor"] = ui_fgcolor
    spec["template_fields"] = template_fields
    spec["args"] = args
    return OperatorResult(spec, None, omitted)


class ProviderResult(NamedTuple):
    """The spec of one provider, and what was left out of it."""

    spec: dict[str, Any]
    skipped: dict[str, str]
    omitted: dict[str, list[str]]


def build_provider_spec(provider_id: str) -> ProviderResult:
    """Import every operator and sensor module of the provider *provider_id* and describe its classes."""
    import yaml

    from airflow.sdk.bases.operator import BaseOperator
    from airflow.sdk.bases.sensor import BaseSensorOperator

    provider_yaml = PROVIDERS_DIR / provider_id.replace(".", "/") / "provider.yaml"
    info = yaml.safe_load(provider_yaml.read_text())
    modules = sorted(
        {
            module
            for section in ("operators", "sensors")
            for entry in info.get(section, [])
            for module in entry.get("python-modules", [])
        }
    )
    operators: dict[str, Any] = {}
    skipped: dict[str, str] = {}
    omitted: dict[str, list[str]] = {}
    for module_name in modules:
        try:
            module = importlib.import_module(module_name)
        except Exception as exc:
            skipped[module_name] = f"cannot be imported: {type(exc).__name__}"
            continue
        for name, cls in sorted(vars(module).items()):
            if (
                not inspect.isclass(cls)
                or cls.__module__ != module_name
                or name.startswith("_")
                or not issubclass(cls, BaseOperator)
            ):
                continue
            class_path = f"{module_name}.{name}"
            if not _implements_execution(cls, BaseOperator, BaseSensorOperator):
                skipped[class_path] = "base class"
                continue
            result = build_operator_spec(cls, BaseOperator)
            if result.skipped:
                skipped[class_path] = result.skipped
                continue
            operators[class_path] = result.spec
            if result.omitted:
                omitted[class_path] = result.omitted
    spec = {
        "spec_version": SPEC_VERSION,
        "package": info["package-name"],
        "version": info["versions"][0],
        "operators": operators,
    }
    return ProviderResult(spec, skipped, omitted)


def _implements_execution(cls: type, base: type, sensor_base: type) -> bool:
    if inspect.isabstract(cls):
        return False
    if issubclass(cls, sensor_base):
        return cls.poke is not sensor_base.poke or cls.execute is not sensor_base.execute  # type: ignore[attr-defined]
    return cls.execute is not base.execute  # type: ignore[attr-defined]


def render_spec(spec: dict[str, Any]) -> str:
    """Render *spec* with one argument per line, so a changed argument is a one-line diff."""
    inlined: dict[str, str] = {}

    def inline(value: Any) -> str:
        key = f"@@{len(inlined)}@@"
        inlined[json.dumps(key)] = json.dumps(value, ensure_ascii=False)
        return key

    def shape(operator: dict[str, Any]) -> dict[str, Any]:
        args = {
            **operator["args"],
            "properties": {k: inline(v) for k, v in operator["args"]["properties"].items()},
        }
        if "required" in args:
            args["required"] = inline(args["required"])
        return {**operator, "template_fields": inline(operator["template_fields"]), "args": args}

    shaped = {**spec, "operators": {path: shape(operator) for path, operator in spec["operators"].items()}}
    rendered = json.dumps(shaped, indent=2, ensure_ascii=False)
    for key, value in inlined.items():
        rendered = rendered.replace(key, value)
    return rendered + "\n"


def get_spec_path(providers_dir: Path, provider_id: str) -> Path:
    return providers_dir / provider_id.replace(".", "/") / SPEC_FILE_NAME


def validate_spec(spec: dict[str, Any]) -> None:
    """Raise ``jsonschema.ValidationError`` when *spec* does not follow the spec schema."""
    import jsonschema

    jsonschema.validate(spec, json.loads(SCHEMA_PATH.read_text()))


def print_report(provider_id: str, result: ProviderResult) -> None:
    operators = result.spec["operators"]
    print(f"{provider_id}: {len(operators)} operators, {len(result.skipped)} skipped", file=sys.stderr)
    for name, reason in sorted(result.skipped.items()):
        print(f"  skipped {name}: {reason}", file=sys.stderr)
    for name, args in sorted(result.omitted.items()):
        print(f"  {name} omits {', '.join(args)}", file=sys.stderr)


def run_in_provider_environment(provider_id: str, providers_dir: Path, *, check: bool, report: bool) -> int:
    """Run this script for *provider_id* in the environment of its own distribution."""
    project = PROVIDERS_DIR / provider_id.replace(".", "/")
    command = ["uv", "run", "--frozen", "--project", str(project), "python", __file__, "--no-uv"]
    command += ["--allow-list", provider_id, "--providers-dir", str(providers_dir)]
    if check:
        command.append("--check")
    if report:
        command.append("--report")
    return subprocess.run(command, check=False, cwd=REPO_ROOT).returncode


def parse_allow_list(values: list[str]) -> list[str]:
    providers = [item.strip() for value in values for item in value.split(",") if item.strip()]
    for provider_id in providers:
        if not (PROVIDERS_DIR / provider_id.replace(".", "/") / "provider.yaml").is_file():
            raise SystemExit(f"Unknown provider {provider_id!r}: no providers/.../provider.yaml for it")
    return sorted(set(providers))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument(
        "--allow-list",
        action="append",
        required=True,
        metavar="PROVIDER[,PROVIDER...]",
        help="Provider ids to generate specs for, such as amazon,common.ai. May be repeated.",
    )
    parser.add_argument(
        "--providers-dir",
        type=Path,
        default=PROVIDERS_DIR,
        help="Directory each provider's operator-spec.json is written under.",
    )
    parser.add_argument("--no-uv", action="store_true", help="Read the providers in this interpreter.")
    parser.add_argument("--check", action="store_true", help="Fail when a spec file is out of date.")
    parser.add_argument("--report", action="store_true", help="List the operators skipped and their reasons.")
    args = parser.parse_args(argv)

    providers = parse_allow_list(args.allow_list)
    if not args.no_uv:
        results = [
            run_in_provider_environment(provider_id, args.providers_dir, check=args.check, report=args.report)
            for provider_id in providers
        ]
        return max(results, default=0)

    script = Path(__file__).relative_to(REPO_ROOT)
    status = 0
    for provider_id in providers:
        result = build_provider_spec(provider_id)
        validate_spec(result.spec)
        rendered = render_spec(result.spec)
        path = get_spec_path(args.providers_dir, provider_id)
        if args.report:
            print_report(provider_id, result)
        if args.check:
            if not path.is_file() or path.read_text() != rendered:
                print(f"{path} is out of date. Re-run {script} --allow-list {provider_id}", file=sys.stderr)
                status = 1
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(rendered)
        print(f"{provider_id}: {len(result.spec['operators'])} operators -> {path}", file=sys.stderr)
    return status


if __name__ == "__main__":
    sys.exit(main())
