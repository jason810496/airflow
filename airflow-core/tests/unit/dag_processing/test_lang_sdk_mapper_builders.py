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
"""How the Dag processor builds the partition mappers, windows and wait policies a language SDK writes."""

from __future__ import annotations

import re
from typing import Any

import pytest

from airflow.dag_processing.post_parse.builders import (
    PARTITIONED_ASSET_TIMETABLE,
    PluginMapperRef,
    build_mapper,
    iter_partition_mappers,
    iter_plugin_mappers,
)
from airflow.example_dags.plugins.custom_partition_mapper import PrefixStripMapper
from airflow.sdk import (
    AllowedKeyMapper,
    ChainMapper,
    DayWindow,
    FanOutMapper,
    FixedKeyMapper,
    HourWindow,
    IdentityMapper,
    MinimumCount,
    MonthWindow,
    ProductMapper,
    QuarterWindow,
    RollupMapper,
    SegmentWindow,
    StartOfDayMapper,
    StartOfHourMapper,
    StartOfMonthMapper,
    StartOfQuarterMapper,
    StartOfWeekMapper,
    StartOfYearMapper,
    WaitForAll,
    WeekWindow,
    Window,
    YearWindow,
)
from airflow.serialization.encoders import (
    _Serializer,
    encode_partition_mapper,
    encode_wait_policy,
    encode_window,
)

PATHS: dict[type, str] = {
    **_Serializer.BUILTIN_PARTITION_MAPPERS,
    **_Serializer.BUILTIN_WINDOWS,
    **_Serializer.BUILTIN_WAIT_POLICIES,
}
TEMPORAL = (
    StartOfHourMapper,
    StartOfDayMapper,
    StartOfWeekMapper,
    StartOfMonthMapper,
    StartOfQuarterMapper,
    StartOfYearMapper,
)
PLUGIN = "airflow.example_dags.plugins.custom_partition_mapper.PrefixStripMapper"


def env(cls: type | str, **kwargs: Any) -> dict[str, Any]:
    """Return what an SDK writes for the constructor *cls* called with *kwargs*."""
    return {"__type": PATHS[cls] if isinstance(cls, type) else cls, "__kwargs": kwargs}


def no_plugin(location: str) -> Any:
    raise AssertionError(f"Nothing should ask for a plugin mapper at {location}")


def build(envelope: Any, location: str = "/m") -> Any:
    return build_mapper(envelope, location, no_plugin)


MAPPER_CASES = [
    pytest.param(env(IdentityMapper), IdentityMapper(), id="identity"),
    pytest.param(
        env(IdentityMapper, max_downstream_keys=5), IdentityMapper(max_downstream_keys=5), id="identity limit"
    ),
    pytest.param(env(FixedKeyMapper, downstream_key="all"), FixedKeyMapper("all"), id="fixed key"),
    pytest.param(
        env(AllowedKeyMapper, allowed_keys=["eu", "us"], max_downstream_keys=2),
        AllowedKeyMapper(["eu", "us"], max_downstream_keys=2),
        id="allowed key",
    ),
    *(pytest.param(env(cls), cls(), id=f"{cls.__name__} defaults") for cls in TEMPORAL),
    *(
        pytest.param(
            env(
                cls,
                timezone="Europe/Amsterdam",
                input_format="%Y-%m-%d",
                output_format="%Y",
                max_downstream_keys=9,
            ),
            cls(
                timezone="Europe/Amsterdam",
                input_format="%Y-%m-%d",
                output_format="%Y",
                max_downstream_keys=9,
            ),
            id=f"{cls.__name__} options",
        )
        for cls in TEMPORAL
    ),
    pytest.param(
        env(ChainMapper, mappers=[env(StartOfWeekMapper), env(StartOfMonthMapper)], max_downstream_keys=1),
        ChainMapper(StartOfWeekMapper(), StartOfMonthMapper(), max_downstream_keys=1),
        id="chain of two",
    ),
    pytest.param(
        env(
            ChainMapper,
            mappers=[env(StartOfHourMapper), env(StartOfDayMapper), env(FixedKeyMapper, downstream_key="x")],
        ),
        ChainMapper(StartOfHourMapper(), StartOfDayMapper(), FixedKeyMapper("x")),
        id="chain of three",
    ),
    pytest.param(
        env(ProductMapper, mappers=[env(IdentityMapper), env(AllowedKeyMapper, allowed_keys=["eu"])]),
        ProductMapper(IdentityMapper(), AllowedKeyMapper(["eu"])),
        id="product",
    ),
    pytest.param(
        env(
            ProductMapper,
            mappers=[env(IdentityMapper), env(StartOfDayMapper)],
            delimiter=":",
            max_downstream_keys=4,
        ),
        ProductMapper(IdentityMapper(), StartOfDayMapper(), delimiter=":", max_downstream_keys=4),
        id="product with a delimiter",
    ),
    pytest.param(
        env(RollupMapper, upstream_mapper=env(StartOfHourMapper), window=env(HourWindow)),
        RollupMapper(upstream_mapper=StartOfHourMapper(), window=HourWindow()),
        id="rollup",
    ),
    pytest.param(
        env(
            RollupMapper,
            upstream_mapper=env(StartOfDayMapper),
            window=env(DayWindow, direction="forward"),
            wait_policy=env(WaitForAll),
        ),
        RollupMapper(
            upstream_mapper=StartOfDayMapper(),
            window=DayWindow(direction=Window.Direction.FORWARD),
            wait_policy=WaitForAll(),
        ),
        id="rollup waits for all",
    ),
    pytest.param(
        env(
            RollupMapper,
            upstream_mapper=env(StartOfMonthMapper, input_format="%Y-%m-%d"),
            window=env(MonthWindow),
            wait_policy=env(MinimumCount, n=-2),
            max_downstream_keys=3,
        ),
        RollupMapper(
            upstream_mapper=StartOfMonthMapper(input_format="%Y-%m-%d"),
            window=MonthWindow(),
            wait_policy=MinimumCount(-2),
            max_downstream_keys=3,
        ),
        id="rollup with a minimum count",
    ),
    pytest.param(
        env(
            RollupMapper,
            upstream_mapper=env(FixedKeyMapper, downstream_key="all_regions"),
            window=env(SegmentWindow, segments=["eu", "us"]),
            wait_policy=env(MinimumCount, n=1),
        ),
        RollupMapper(
            upstream_mapper=FixedKeyMapper("all_regions"),
            window=SegmentWindow(["eu", "us"]),
            wait_policy=MinimumCount(1),
        ),
        id="rollup over segments",
    ),
    pytest.param(
        env(
            RollupMapper,
            upstream_mapper=env(StartOfQuarterMapper),
            window=env(QuarterWindow, direction="backward"),
        ),
        RollupMapper(
            upstream_mapper=StartOfQuarterMapper(), window=QuarterWindow(direction=Window.Direction.BACKWARD)
        ),
        id="rollup with a backward window",
    ),
    pytest.param(
        env(RollupMapper, upstream_mapper=env(StartOfYearMapper), window=env(YearWindow)),
        RollupMapper(upstream_mapper=StartOfYearMapper(), window=YearWindow()),
        id="rollup over a year",
    ),
    pytest.param(
        env(FanOutMapper, upstream_mapper=env(StartOfWeekMapper), window=env(WeekWindow)),
        FanOutMapper(upstream_mapper=StartOfWeekMapper(), window=WeekWindow()),
        id="fan out with the default downstream mapper",
    ),
    pytest.param(
        env(
            FanOutMapper,
            upstream_mapper=env(StartOfWeekMapper),
            window=env(WeekWindow, direction="backward"),
            max_downstream_keys=7,
        ),
        FanOutMapper(
            upstream_mapper=StartOfWeekMapper(),
            window=WeekWindow(direction=Window.Direction.BACKWARD),
            max_downstream_keys=7,
        ),
        id="fan out backward",
    ),
    pytest.param(
        env(
            FanOutMapper,
            upstream_mapper=env(StartOfDayMapper),
            window=env(HourWindow),
            downstream_mapper=env(StartOfHourMapper),
        ),
        FanOutMapper(
            upstream_mapper=StartOfDayMapper(), window=HourWindow(), downstream_mapper=StartOfHourMapper()
        ),
        id="fan out with a downstream mapper",
    ),
    pytest.param(
        env(
            FanOutMapper,
            upstream_mapper=env(IdentityMapper),
            window=env(SegmentWindow, segments=["eu", "us"]),
            downstream_mapper=env(IdentityMapper),
        ),
        FanOutMapper(
            upstream_mapper=IdentityMapper(),
            window=SegmentWindow(["eu", "us"]),
            downstream_mapper=IdentityMapper(),
        ),
        id="fan out over segments",
    ),
]


def _paths(value: Any) -> set[str]:
    """Return every import path in an envelope, at any depth."""
    if isinstance(value, dict):
        found = {value["__type"]} if "__type" in value else set()
        return found.union(*(_paths(item) for item in value.values()))
    if isinstance(value, list):
        return set().union(*(_paths(item) for item in value))
    return set()


class TestBuildMapper:
    @pytest.mark.parametrize(("envelope", "direct"), MAPPER_CASES)
    def test_a_mapper_is_the_one_a_python_dag_constructs(self, envelope, direct):
        built = build(envelope)

        assert type(built) is type(direct)
        assert encode_partition_mapper(built) == encode_partition_mapper(direct)

    def test_every_built_in_mapper_window_and_wait_policy_is_built(self):
        covered = set().union(*(_paths(case.values[0]) for case in MAPPER_CASES))

        assert covered == set(PATHS.values())

    @pytest.mark.parametrize(
        ("window", "direct"),
        [
            pytest.param(env(cls), cls(), id=cls.__name__)
            for cls in (HourWindow, DayWindow, WeekWindow, MonthWindow, QuarterWindow, YearWindow)
        ],
    )
    def test_a_window_is_the_one_a_python_dag_constructs(self, window, direct):
        mapper = build(
            env(
                FanOutMapper,
                upstream_mapper=env(StartOfHourMapper),
                window=window,
                downstream_mapper=env(IdentityMapper),
            )
        )

        assert encode_window(mapper.window) == encode_window(direct)

    def test_a_wait_policy_is_the_one_a_python_dag_constructs(self):
        mapper = build(
            env(
                RollupMapper,
                upstream_mapper=env(StartOfDayMapper),
                window=env(DayWindow),
                wait_policy=env(MinimumCount, n=5),
            )
        )

        assert encode_wait_policy(mapper.wait_policy) == encode_wait_policy(MinimumCount(5))

    def test_an_argument_that_is_null_is_one_that_is_left_out(self):
        built = build(
            env(
                RollupMapper,
                upstream_mapper=env(StartOfDayMapper, timezone=None, output_format=None),
                window=env(DayWindow, direction=None),
                wait_policy=None,
                max_downstream_keys=None,
            )
        )

        assert encode_partition_mapper(built) == encode_partition_mapper(
            RollupMapper(upstream_mapper=StartOfDayMapper(), window=DayWindow())
        )

    def test_an_envelope_without_arguments_takes_the_defaults(self):
        assert encode_partition_mapper(build({"__type": PATHS[IdentityMapper]})) == encode_partition_mapper(
            IdentityMapper()
        )

    def test_a_plugin_mapper_is_the_one_the_resolver_returns_for_its_place(self):
        asked: list[str] = []

        def resolve(location: str) -> Any:
            asked.append(location)
            return PrefixStripMapper("eu")

        built = build_mapper(
            env(
                ChainMapper,
                mappers=[env(PLUGIN, prefix="eu"), env(FixedKeyMapper, downstream_key="all")],
            ),
            "/m",
            resolve,
        )

        assert asked == ["/m/__kwargs/mappers/0"]
        assert encode_partition_mapper(built) == encode_partition_mapper(
            ChainMapper(PrefixStripMapper("eu"), FixedKeyMapper("all"))
        )

    def test_a_plugin_mapper_is_the_upstream_mapper_of_a_rollup(self):
        built = build_mapper(
            env(
                RollupMapper,
                upstream_mapper=env(PLUGIN, prefix="eu"),
                window=env(SegmentWindow, segments=["a"]),
            ),
            "/m",
            lambda location: PrefixStripMapper("eu"),
        )

        assert encode_partition_mapper(built) == encode_partition_mapper(
            RollupMapper(upstream_mapper=PrefixStripMapper("eu"), window=SegmentWindow(["a"]))
        )


def _error(message: str) -> str:
    return re.escape(message)


class TestBuildMapperErrors:
    @pytest.mark.parametrize(
        ("envelope", "message"),
        [
            pytest.param("identity", "expected an object with the import path", id="not an object"),
            pytest.param({"__kwargs": {}}, "expected an object with the import path", id="no type"),
            pytest.param({"__type": 3}, "expected an object with the import path", id="type not a string"),
            pytest.param(
                {"__type": PATHS[IdentityMapper], "__var": {}}, "unexpected key __var", id="stored form"
            ),
            pytest.param(
                {"__type": PATHS[IdentityMapper], "__kwargs": []}, "'__kwargs' must be an object", id="kwargs"
            ),
            pytest.param(env(IdentityMapper, other=1), "unexpected argument 'other'", id="unknown argument"),
            pytest.param(
                env(IdentityMapper, b=1, a=2), "unexpected argument 'a', 'b'", id="unknown arguments"
            ),
            pytest.param(
                env(IdentityMapper, max_downstream_keys=0),
                "max_downstream_keys must be a positive integer",
                id="limit zero",
            ),
            pytest.param(
                env(IdentityMapper, max_downstream_keys=True),
                "max_downstream_keys must be an integer",
                id="limit boolean",
            ),
            pytest.param(
                env(IdentityMapper, max_downstream_keys="3"),
                "max_downstream_keys must be an integer",
                id="limit string",
            ),
            pytest.param(env(FixedKeyMapper), "downstream_key is required", id="fixed key without key"),
            pytest.param(
                env(FixedKeyMapper, downstream_key=""), "must be a non-empty str", id="fixed key empty"
            ),
            pytest.param(
                env(AllowedKeyMapper, allowed_keys="eu"),
                "allowed_keys must be a list of strings",
                id="allowed keys string",
            ),
            pytest.param(
                env(StartOfDayMapper, timezone="Not/AZone"),
                "timezone must be a timezone name, got 'Not/AZone'",
                id="timezone",
            ),
            pytest.param(env(StartOfDayMapper, input_format=3), "input_format must be a string", id="format"),
            pytest.param(
                env(ChainMapper, mappers=[env(IdentityMapper)]),
                "mappers must be a list of at least 2 envelopes",
                id="chain of one",
            ),
            pytest.param(
                env(ProductMapper, mappers=env(IdentityMapper)),
                "mappers must be a list of at least 2 envelopes",
                id="product of one mapper",
            ),
            pytest.param(env(ChainMapper), "mappers is required", id="chain without mappers"),
            pytest.param(
                env(ProductMapper, mappers=[env(IdentityMapper), env(IdentityMapper)], delimiter=1),
                "delimiter must be a string",
                id="delimiter",
            ),
            pytest.param(
                env(RollupMapper, window=env(DayWindow)), "upstream_mapper is required", id="rollup upstream"
            ),
            pytest.param(
                env(RollupMapper, upstream_mapper=env(StartOfDayMapper)),
                "window is required",
                id="rollup window",
            ),
            pytest.param(
                env(RollupMapper, upstream_mapper=env(IdentityMapper), window=env(DayWindow)),
                "DayWindow expects decoded values of type 'datetime', but IdentityMapper decodes to 'str'",
                id="rollup granularity",
            ),
            pytest.param(
                env(
                    RollupMapper,
                    upstream_mapper=env(StartOfDayMapper),
                    window=env(DayWindow),
                    downstream_mapper=env(IdentityMapper),
                ),
                "unexpected argument 'downstream_mapper'",
                id="rollup downstream mapper",
            ),
            pytest.param(
                env(FanOutMapper, upstream_mapper=env(StartOfHourMapper), window=env(HourWindow)),
                "FanOutMapper has no default downstream_mapper for window type HourWindow",
                id="fan out needs a downstream mapper",
            ),
            pytest.param(
                env(
                    FanOutMapper,
                    upstream_mapper=env(StartOfDayMapper),
                    window=env(DayWindow),
                    wait_policy=env(WaitForAll),
                ),
                "unexpected argument 'wait_policy'",
                id="fan out wait policy",
            ),
        ],
    )
    def test_a_mapper_that_cannot_be_built_says_why_and_where(self, envelope, message):
        with pytest.raises(ValueError, match=rf"^Invalid partition mapper at /m: .*{_error(message)}"):
            build(envelope)

    @pytest.mark.parametrize(
        ("window", "message"),
        [
            pytest.param(
                env(DayWindow, direction="sideways"),
                "direction must be 'forward' or 'backward'",
                id="direction",
            ),
            pytest.param(
                env(DayWindow, direction=1),
                "direction must be 'forward' or 'backward'",
                id="direction number",
            ),
            pytest.param(
                env(DayWindow, segments=["a"]), "unexpected argument 'segments'", id="segments on a day"
            ),
            pytest.param(env(SegmentWindow), "segments is required", id="segments missing"),
            pytest.param(
                env(SegmentWindow, segments="eu"), "segments must be a list of strings", id="segments string"
            ),
            pytest.param(
                env(SegmentWindow, segments=[]), "requires at least one segment key", id="no segments"
            ),
            pytest.param(env(SegmentWindow, segments=["a", ""]), "must be non-empty", id="empty segment"),
            pytest.param(
                env(SegmentWindow, segments=["a"], direction="forward"),
                "unexpected argument 'direction'",
                id="direction on segments",
            ),
            pytest.param(
                env("my_plugin.windows.Fiscal"),
                "my_plugin.windows.Fiscal is not a built-in window",
                id="plugin window",
            ),
            pytest.param(
                env("airflow.partition_mappers.window.Window"),
                "airflow.partition_mappers.window.Window is not a built-in window",
                id="window base class",
            ),
            pytest.param(env(IdentityMapper), "is not a built-in window", id="a mapper as a window"),
        ],
    )
    def test_a_window_that_cannot_be_built_says_why_and_where(self, window, message):
        envelope = env(RollupMapper, upstream_mapper=env(StartOfDayMapper), window=window)

        with pytest.raises(ValueError, match=rf"^Invalid window at /m/__kwargs/window: .*{_error(message)}"):
            build(envelope)

    @pytest.mark.parametrize(
        ("policy", "message"),
        [
            pytest.param(env(MinimumCount), "n is required", id="count missing"),
            pytest.param(env(MinimumCount, n=0), "MinimumCount(0) is degenerate", id="count zero"),
            pytest.param(env(MinimumCount, n=2.5), "n must be an integer", id="count fraction"),
            pytest.param(env(MinimumCount, n="2"), "n must be an integer", id="count string"),
            pytest.param(env(WaitForAll, n=1), "unexpected argument 'n'", id="count on wait for all"),
            pytest.param(
                env("my_plugin.policies.Quorum"),
                "my_plugin.policies.Quorum is not a built-in wait policy",
                id="plugin policy",
            ),
        ],
    )
    def test_a_wait_policy_that_cannot_be_built_says_why_and_where(self, policy, message):
        envelope = env(
            RollupMapper, upstream_mapper=env(StartOfDayMapper), window=env(DayWindow), wait_policy=policy
        )

        with pytest.raises(
            ValueError, match=rf"^Invalid wait policy at /m/__kwargs/wait_policy: .*{_error(message)}"
        ):
            build(envelope)

    def test_an_error_in_a_nested_mapper_names_where_it_sits(self):
        envelope = env(
            ChainMapper,
            mappers=[
                env(IdentityMapper),
                env(
                    RollupMapper,
                    upstream_mapper=env(StartOfDayMapper, timezone="Not/AZone"),
                    window=env(DayWindow),
                ),
            ],
        )

        with pytest.raises(
            ValueError,
            match=r"^Invalid partition mapper at /m/__kwargs/mappers/1/__kwargs/upstream_mapper: timezone",
        ):
            build(envelope)


class TestIterPluginMappers:
    def test_a_mapper_that_is_not_a_built_in_is_a_plugin_mapper(self):
        refs = list(iter_plugin_mappers(env(PLUGIN, prefix="eu"), "/m"))

        assert refs == [PluginMapperRef(location="/m", import_path=PLUGIN, kwargs={"prefix": "eu"})]

    def test_a_mapper_without_arguments_has_none(self):
        [ref] = iter_plugin_mappers({"__type": PLUGIN}, "/m")

        assert ref.kwargs == {}

    def test_built_ins_have_no_plugin_mapper(self):
        assert [ref for case in MAPPER_CASES for ref in iter_plugin_mappers(case.values[0], "/m")] == []

    def test_a_plugin_mapper_is_found_where_it_is_nested(self):
        envelope = env(
            ChainMapper,
            mappers=[
                env(PLUGIN, prefix="a"),
                env(
                    ProductMapper,
                    mappers=[
                        env(IdentityMapper),
                        env(
                            FanOutMapper,
                            upstream_mapper=env("my.Upstream"),
                            window=env(WeekWindow),
                            downstream_mapper=env("my.Downstream", n=1),
                        ),
                    ],
                ),
            ],
        )

        refs = list(iter_plugin_mappers(envelope, "/m"))

        assert [(ref.location, ref.import_path) for ref in refs] == [
            ("/m/__kwargs/mappers/0", PLUGIN),
            ("/m/__kwargs/mappers/1/__kwargs/mappers/1/__kwargs/upstream_mapper", "my.Upstream"),
            ("/m/__kwargs/mappers/1/__kwargs/mappers/1/__kwargs/downstream_mapper", "my.Downstream"),
        ]

    def test_a_plugin_mapper_of_a_rollup_is_found(self):
        envelope = env(RollupMapper, upstream_mapper=env(PLUGIN), window=env(DayWindow))

        assert [ref.location for ref in iter_plugin_mappers(envelope, "/m")] == [
            "/m/__kwargs/upstream_mapper"
        ]

    def test_an_envelope_that_is_not_the_shape_an_sdk_writes_is_an_error(self):
        with pytest.raises(ValueError, match="Invalid partition mapper at /m/__kwargs/mappers/1: "):
            list(iter_plugin_mappers(env(ChainMapper, mappers=[env(PLUGIN), 3]), "/m"))


def _timetable(**kwargs: Any) -> dict[str, Any]:
    return {"timetable": {"__type": PARTITIONED_ASSET_TIMETABLE, "__kwargs": kwargs}}


class TestIterPartitionMappers:
    def test_the_default_mapper_and_the_mapper_of_each_pair_are_found_where_they_sit(self):
        identity, day, hour = env(IdentityMapper), env(StartOfDayMapper), env(StartOfHourMapper)
        dag = _timetable(
            assets={}, default_mapper=identity, mappers=[[{"name": "a"}, day], [{"name": "b"}, hour]]
        )

        assert list(iter_partition_mappers(dag)) == [
            ("/timetable/__kwargs/default_mapper", identity),
            ("/timetable/__kwargs/mappers/0/1", day),
            ("/timetable/__kwargs/mappers/1/1", hour),
        ]

    def test_a_schedule_without_mappers_has_none(self):
        assert list(iter_partition_mappers(_timetable(assets={}))) == []

    @pytest.mark.parametrize(
        "timetable",
        [
            pytest.param("@daily", id="string"),
            pytest.param(None, id="null"),
            pytest.param(
                {"__type": PARTITIONED_ASSET_TIMETABLE, "__var": {"default_partition_mapper": {}}},
                id="stored form",
            ),
            pytest.param(
                {"__type": "airflow.timetables.simple.AssetTriggeredTimetable", "__kwargs": {"mappers": []}},
                id="other timetable",
            ),
            pytest.param({"__type": PARTITIONED_ASSET_TIMETABLE, "__kwargs": []}, id="arguments not a map"),
        ],
    )
    def test_a_schedule_that_is_not_a_partitioned_one_in_the_sdk_form_has_none(self, timetable):
        assert list(iter_partition_mappers({"timetable": timetable})) == []

    @pytest.mark.parametrize(
        ("mappers", "message"),
        [
            pytest.param({"a": 1}, "/timetable/__kwargs/mappers: expected a list of pairs", id="not a list"),
            pytest.param(
                [[{"name": "a"}]],
                "/timetable/__kwargs/mappers/0: expected a pair of an asset and a mapper",
                id="short pair",
            ),
            pytest.param(
                ["a"],
                "/timetable/__kwargs/mappers/0: expected a pair of an asset and a mapper",
                id="not a pair",
            ),
        ],
    )
    def test_mappers_that_are_not_pairs_are_an_error(self, mappers, message):
        with pytest.raises(ValueError, match=f"Invalid partition mapper config at {re.escape(message)}"):
            list(iter_partition_mappers(_timetable(assets={}, mappers=mappers)))
