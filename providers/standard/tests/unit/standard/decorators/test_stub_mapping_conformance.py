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
"""
Conformance of mapped stub-task resolution (ADR-0016).

Every mapping form is resolved with the same supervisor responses three ways, and each map index must
get the same arguments, or the same skip, from all of them:

1. Python's own resolution of the task, as the reference.
2. The supervisor's sidecar, from the Python Dag's own stub task.
3. The supervisor's sidecar, from the serialized Dag, as a Dag definition's runtime sends it, followed
   by the runtime's own steps such as applying ``map()`` callables.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping, Sequence
from typing import Any
from unittest import mock

import pytest

from airflow.providers.standard.decorators.stub import stub
from airflow.sdk import DAG, task, task_group
from airflow.sdk.api.datamodels._generated import TaskInstance
from airflow.sdk.definitions.xcom_arg import MapXComArg
from airflow.sdk.exceptions import AirflowSkipException
from airflow.sdk.execution_time.comms import (
    ErrorResponse,
    GetTICount,
    GetXCom,
    GetXComCount,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    TICount,
    XComCountResponse,
    XComResult,
    XComSequenceIndexResult,
    XComSequenceSliceResult,
)
from airflow.sdk.execution_time.lazy_sequence import LazyXComSequence
from airflow.serialization.enums import Encoding
from airflow.serialization.serialized_objects import DagSerialization

from tests_common.test_utils.version_compat import AIRFLOW_V_3_5_PLUS

pytestmark = pytest.mark.skipif(
    not AIRFLOW_V_3_5_PLUS, reason="mapped stub resolution was added in Airflow 3.5"
)

if AIRFLOW_V_3_5_PLUS:
    from airflow.sdk.api.datamodels._generated import TaskArgBinding
    from airflow.sdk.coordinators._dag_definition_mapping import resolve_dag_definition_bindings
    from airflow.sdk.coordinators._stub_mapping import resolve_python_dag_bindings, should_resolve_bindings

SKIPPED = "skipped"
SPREAD_NAME = "**"


def inc(x):
    return x + 1


def skip_two(x):
    if x == 2:
        raise AirflowSkipException("two is not wanted")
    return x


def to_kwargs(pair):
    return {"x": pair[0], "y": pair[1]}


@task
def nums():
    return [1, 2]


@task
def letters():
    return ["a", "b", "c"]


@task
def produce(v):
    return v


@task
def dicts():
    return [{"x": 1, "y": "a"}, {"x": 2}]


def fn_xy(x: Any, y: Any = "dflt"): ...


def fn_xyz(x: Any, y: Any, z: int = 3): ...


def fn_v(v: int): ...


def fn_wv(w: int, v: int): ...


def fn_all(values: list): ...


def fn_pair(pair: Any): ...


def cross_product():
    with DAG("d") as dag:
        stub(fn_xyz).partial(z=5).expand(x=nums(), y=["a", "b"])
    return dag, "fn_xyz", {("nums", -1): [1, 2]}, {"fn_xyz": 4}


def literal_with_default():
    with DAG("d") as dag:
        stub(fn_xy).expand(x=[10, 20, 30])
    return dag, "fn_xy", {}, {"fn_xy": 3}


def literal_dict():
    with DAG("d") as dag:
        stub(fn_pair).expand(pair={"env": "prod", "team": "data"})
    return dag, "fn_pair", {}, {"fn_pair": 2}


def mapped_upstream():
    with DAG("d") as dag:
        stub(fn_xy).expand(x=produce.expand(v=[1, 2, 3]))
    xcoms = {("produce", 0): 1, ("produce", 1): 2, ("produce", 2): 3}
    return dag, "fn_xy", xcoms, {"fn_xy": 3, "produce": 3}


def partial_mapped_upstream():
    with DAG("d") as dag:
        stub(fn_xy).partial(y=produce.expand(v=[1, 2])).expand(x=[10, 20])
    xcoms = {("produce", 0): 1, ("produce", 1): 2}
    return dag, "fn_xy", xcoms, {"fn_xy": 2, "produce": 2}


def zip_concat_map():
    with DAG("d") as dag:
        n = nums()
        stub(fn_xyz).expand(x=n.zip(letters(), fillvalue="?"), y=n.concat(n), z=n.map(inc))
    return dag, "fn_xyz", {("nums", -1): [1, 2], ("letters", -1): ["a", "b", "c"]}, {"fn_xyz": 24}


def zip_under_map():
    with DAG("d") as dag:
        stub(fn_xy).expand(x=nums().zip(letters()).map(to_kwargs))
    return dag, "fn_xy", {("nums", -1): [1, 2], ("letters", -1): ["a", "b", "c"]}, {"fn_xy": 2}


def map_skips_an_instance():
    with DAG("d") as dag:
        stub(fn_xy).expand(x=nums().map(skip_two))
    return dag, "fn_xy", {("nums", -1): [1, 2]}, {"fn_xy": 2}


def expand_kwargs_literal():
    with DAG("d") as dag:
        stub(fn_xy).expand_kwargs([{"x": 1}, {"x": 7, "y": "own"}])
    return dag, "fn_xy", {}, {"fn_xy": 2}


def expand_kwargs_replacing_partial():
    with DAG("d") as dag:
        stub(fn_xy).partial(y="part").expand_kwargs([{"x": 1}, {"x": 7, "y": "own"}], strict=False)
    return dag, "fn_xy", {}, {"fn_xy": 2}


def expand_kwargs_upstream():
    with DAG("d") as dag:
        stub(fn_xy).expand_kwargs(dicts())
    return dag, "fn_xy", {("dicts", -1): [{"x": 1, "y": "a"}, {"x": 2}]}, {"fn_xy": 2}


def expand_kwargs_map():
    with DAG("d") as dag:
        stub(fn_xy).expand_kwargs(nums().zip(letters()).map(to_kwargs))
    return dag, "fn_xy", {("nums", -1): [1, 2], ("letters", -1): ["a", "b", "c"]}, {"fn_xy": 2}


def _group_dag():
    with DAG("d") as dag:

        @task_group
        def tg(v):
            return stub(fn_wv)(w=stub(fn_v)(v), v=v)

        stub(fn_all)(tg.expand(v=nums().map(inc)))
    xcoms = {
        ("nums", -1): [1, 2, 3],
        ("tg.fn_v", 0): 20,
        ("tg.fn_v", 1): 30,
        ("tg.fn_v", 2): 40,
        ("tg.fn_wv", 0): 200,
        ("tg.fn_wv", 1): 300,
        ("tg.fn_wv", 2): 400,
    }
    return dag, xcoms, {"tg.fn_v": 3, "tg.fn_wv": 3, "tg": 3}


def group_arg():
    dag, xcoms, counts = _group_dag()
    return dag, "tg.fn_v", xcoms, counts


def group_same_group_upstream():
    dag, xcoms, counts = _group_dag()
    return dag, "tg.fn_wv", xcoms, counts


def group_reduce():
    dag, xcoms, counts = _group_dag()
    return dag, "fn_all", xcoms, counts


def reduce():
    with DAG("d") as dag:
        stub(fn_all)(produce.expand(v=[1, 2]))
    return dag, "fn_all", {("produce", 0): 1, ("produce", 1): 2}, {"produce": 2}


SCENARIOS = [
    cross_product,
    literal_with_default,
    literal_dict,
    mapped_upstream,
    partial_mapped_upstream,
    zip_concat_map,
    zip_under_map,
    map_skips_an_instance,
    expand_kwargs_literal,
    expand_kwargs_replacing_partial,
    expand_kwargs_upstream,
    expand_kwargs_map,
    group_arg,
    group_same_group_upstream,
    group_reduce,
    reduce,
]

# Where a ``strict`` expand_kwargs() has no key a partial() sets, a Dag definition writes a ``kwargs``
# binding for it and a runtime spreads the dict into the handler's arguments.
SPREAD_SCENARIOS = [expand_kwargs_literal, expand_kwargs_upstream, expand_kwargs_map]


def _make_responder(xcoms: dict[tuple[str, int], Any], counts: dict[str, int]):
    def rows(task_id):
        return [v for (t, i), v in sorted(xcoms.items(), key=lambda kv: kv[0][1]) if t == task_id and i >= 0]

    def respond(msg):
        if isinstance(msg, GetXCom):
            return XComResult(
                key=msg.key, value=xcoms.get((msg.task_id, -1 if msg.map_index is None else msg.map_index))
            )
        if isinstance(msg, GetXComCount):
            return XComCountResponse(len=len(rows(msg.task_id)))
        if isinstance(msg, GetXComSequenceItem):
            values = rows(msg.task_id)
            if -len(values) <= msg.offset < len(values):
                return XComSequenceIndexResult(root=values[msg.offset])
            return ErrorResponse()
        if isinstance(msg, GetXComSequenceSlice):
            return XComSequenceSliceResult(root=rows(msg.task_id)[msg.start : msg.stop : msg.step])
        if isinstance(msg, GetTICount):
            if msg.task_group_id:
                return TICount(count=counts.get(msg.task_group_id, 0))
            return TICount(count=counts.get(msg.task_ids[0], 1))
        return mock.DEFAULT

    return respond


def _normalize(value: Any) -> Any:
    if isinstance(value, LazyXComSequence):
        return ("sequence", value._xcom_arg.operator.task_id)
    if isinstance(value, Mapping):
        return {k: _normalize(v) for k, v in value.items()}
    if isinstance(value, Sequence) and not isinstance(value, str):
        return [_normalize(v) for v in value]
    return value


def _capture(resolve: Callable[[], Any]) -> Any:
    """Get what *resolve* gives, or ``SKIPPED`` if it skips the instance."""
    try:
        return resolve()
    except AirflowSkipException:
        return SKIPPED


def _resolve_in_python(create_runtime_ti, op, map_index: int) -> dict[str, Any]:
    ti = create_runtime_ti(
        task=op if op.is_mapped else op.prepare_for_execution(), dag_id="d", map_index=map_index
    )
    ti.task.render_template_fields(context=ti.get_template_context())
    bound = inspect.signature(ti.task.python_callable).bind(*ti.task.op_args, **ti.task.op_kwargs)
    bound.apply_defaults()
    return _normalize(dict(bound.arguments))


def _receive(bindings: list[dict]) -> dict[str, Any]:
    """What the runtime binds from resolved bindings: each literal's value, or a reduce's lazy sequence."""
    return {
        binding["name"]: ("sequence", binding["task_id"])
        if binding["kind"] == "sequence"
        else _normalize(binding.get("value"))
        for binding in bindings
    }


def _find_callables(op, name: str) -> list:
    """Find the map() callables of argument *name*, which a Dag definition's runtime finds the same way."""
    if op.is_mapped:
        value = op._get_specified_expand_input().value
    else:
        # The scenarios name each group member's parameter after the group key it reads.
        value = op.get_closest_mapped_task_group()._expand_input.value
    source = value.get(name) if isinstance(value, Mapping) else value
    return list(source.callables) if isinstance(source, MapXComArg) else []


def _apply_runtime_steps(bindings: list[dict], op) -> dict[str, Any]:
    """
    Do what ADR-0016's runtime steps do with the bindings.

    For each binding in order: apply its map() callables, take its ``kwarg``, and spread a ``spread``
    dict into the arguments. A spread dict leaves the arguments it does not hold to the handler's own
    defaults.
    """
    args: dict[str, Any] = {}
    spread: dict[str, Any] | None = None
    for binding in bindings:
        if binding["kind"] == "sequence":
            args[binding["name"]] = ("sequence", binding["task_id"])
            continue
        value: Any = binding.get("value")
        if binding.get("apply_map"):
            for fn in _find_callables(op, binding["name"]):
                # JSON has no tuple, so a zip() element reaches a runtime as a list.
                value = fn(tuple(value) if isinstance(value, list) else value)
        if (kwarg := binding.get("kwarg")) is not None:
            value = value[kwarg] if kwarg in value else binding["fallback"]
        if binding.get("spread"):
            spread = value
        else:
            args[binding["name"]] = _normalize(value)
    if spread is not None:
        clashes = args.keys() & spread.keys()
        assert not clashes, f"partial() sets {sorted(clashes)}, which the dict sets too"
        bound = inspect.signature(op.python_callable).bind(**args, **_normalize(spread))
        bound.apply_defaults()
        args = dict(bound.arguments)
    return args


def _get_encoded_task(dag_data: dict, task_id: str) -> dict:
    return {t[Encoding.VAR]["task_id"]: t[Encoding.VAR] for t in dag_data["tasks"]}[task_id]


def _build_spread_bindings(op) -> list[dict]:
    """The bindings a Dag definition writes for ``expand_kwargs()``: a ``param`` per partial() key, then ``kwargs``."""
    return [{"name": name, "kind": "param"} for name in op.partial_kwargs.get("op_kwargs", {})] + [
        {"kind": "kwargs"}
    ]


def _compare(scenario, create_runtime_ti, mock_supervisor_comms, resolve, *, spread: bool = False):
    """
    Check that ``resolve`` gives every map index what Python gives it, and return what that is.

    :param resolve: Called as ``resolve(ti, ti_context, op, dag_data)``, and returns the arguments the
        runtime ends up with.
    :param spread: Replace the Dag's bindings with the ones a Dag definition writes for
        ``expand_kwargs()``.
    """
    dag, task_id, xcoms, counts = scenario()
    op = dag.task_dict[task_id]
    # A Dag definition's runtime sends the same JSON Python serializes for the Dag processor.
    dag_data = DagSerialization.to_dict(dag)["dag"]
    encoded = _get_encoded_task(dag_data, task_id)
    if spread:
        encoded["_arg_bindings"] = _build_spread_bindings(op)
    mock_supervisor_comms.send.side_effect = _make_responder(xcoms, counts)
    arg_bindings = [TaskArgBinding.model_validate(entry) for entry in encoded["_arg_bindings"]]

    def check(map_index: int) -> Any:
        expected = _capture(lambda: _resolve_in_python(create_runtime_ti, op, map_index))
        runtime_ti = create_runtime_ti(task=op, dag_id="d", map_index=map_index)
        ti = TaskInstance.model_validate(
            {field: getattr(runtime_ti, field) for field in TaskInstance.model_fields}
        )
        ti_context = runtime_ti._ti_context_from_server.model_copy(
            update={"arg_bindings": arg_bindings, "expanded_ti_count": counts.get(task_id)}
        )

        assert _capture(lambda: resolve(ti, ti_context, op, dag_data)) == expected, f"map_index={map_index}"
        return expected

    map_indexes = range(counts[task_id]) if op.get_needs_expansion() else [-1]
    return [check(map_index) for map_index in map_indexes]


def _resolve_from_stub_task(ti, ti_context, op, dag_data):
    if not should_resolve_bindings(ti, ti_context.arg_bindings):
        # Nothing varies per map index, so the supervisor passes the bindings on as they are.
        return _receive([binding.model_dump(exclude_unset=True) for binding in ti_context.arg_bindings])
    return _receive(resolve_python_dag_bindings(ti, ti_context, op))


def _resolve_from_dag_definition(ti, ti_context, op, dag_data):
    if not should_resolve_bindings(ti, ti_context.arg_bindings):
        return _receive([binding.model_dump(exclude_unset=True) for binding in ti_context.arg_bindings])
    return _apply_runtime_steps(resolve_dag_definition_bindings(ti, ti_context, dag_data), op)


@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda s: s.__name__)
def test_sidecar_resolves_a_stub_task_like_python(scenario, create_runtime_ti, mock_supervisor_comms):
    _compare(scenario, create_runtime_ti, mock_supervisor_comms, _resolve_from_stub_task)


@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda s: s.__name__)
def test_sidecar_resolves_a_dag_definition_like_python(scenario, create_runtime_ti, mock_supervisor_comms):
    _compare(scenario, create_runtime_ti, mock_supervisor_comms, _resolve_from_dag_definition)


@pytest.mark.parametrize("scenario", SPREAD_SCENARIOS, ids=lambda s: s.__name__)
def test_sidecar_resolves_a_kwargs_binding_like_python(scenario, create_runtime_ti, mock_supervisor_comms):
    _compare(scenario, create_runtime_ti, mock_supervisor_comms, _resolve_from_dag_definition, spread=True)


def test_a_map_callable_that_skips_gives_a_skip_at_that_index(create_runtime_ti, mock_supervisor_comms):
    outcomes = _compare(
        map_skips_an_instance, create_runtime_ti, mock_supervisor_comms, _resolve_from_stub_task
    )

    assert outcomes == [{"x": 1, "y": "dflt"}, SKIPPED]
