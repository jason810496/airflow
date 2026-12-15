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
"""How the Dag processor builds the timetable a language SDK writes as the ``schedule`` of a Dag."""

from __future__ import annotations

import datetime
import re
from typing import Any
from unittest.mock import patch

import pendulum
import pytest

from airflow.dag_processing.post_parse.builders import (
    ASSET_TIMETABLES,
    PluginTimetableRef,
    build_timetable,
    is_stored_form,
    iter_plugin_timetables,
)
from airflow.example_dags.plugins.custom_partition_mapper import PrefixStripMapper
from airflow.example_dags.plugins.custom_partition_timetable import ScheduledRuntimePartitionTimetable
from airflow.exceptions import AirflowTimetableInvalid
from airflow.partition_mappers.base import PartitionMapper as CorePartitionMapper
from airflow.providers.standard.triggers.file import FileDeleteTrigger
from airflow.sdk import (
    Asset,
    AssetAlias,
    AssetAll,
    AssetAndTimeSchedule,
    AssetOrTimeSchedule,
    AssetWatcher,
    CronDataIntervalTimetable,
    CronTriggerTimetable,
    DayWindow,
    DeltaDataIntervalTimetable,
    DeltaTriggerTimetable,
    EventsTimetable,
    IdentityMapper,
    MultipleCronTriggerTimetable,
    PartitionedAssetTimetable,
    RollupMapper,
    StartOfDayMapper,
    StartOfHourMapper,
)
from airflow.sdk.definitions.timetables.assets import AssetTriggeredTimetable, PartitionedAtRuntime
from airflow.sdk.definitions.timetables.simple import ContinuousTimetable, NullTimetable, OnceTimetable
from airflow.sdk.definitions.timetables.trigger import CronPartitionTimetable
from airflow.serialization.encoders import (
    _Serializer,
    encode_asset_like,
    encode_partition_mapper,
    encode_timetable,
)

from tests_common.test_utils.config import conf_vars

PATHS = _Serializer.BUILTIN_TIMETABLES
UTC = pendulum.timezone("UTC")
PLUGIN = "airflow.example_dags.plugins.custom_partition_timetable.ScheduledRuntimePartitionTimetable"
DEFAULT_MAPPER_AT = "/timetable/__kwargs/default_mapper"
FIRST_MAPPER_AT = "/timetable/__kwargs/mappers/0/1"


def env(cls: type | str, **kwargs: Any) -> dict[str, Any]:
    """Return what an SDK writes for the constructor *cls* called with *kwargs*."""
    return {"__type": PATHS[cls] if isinstance(cls, type) else cls, "__kwargs": kwargs}


def asset(name: str, **kwargs: Any) -> dict[str, Any]:
    return encode_asset_like(Asset(name, **kwargs))


def build(
    schedule: Any,
    *,
    timezone: Any = UTC,
    mappers: dict[str, Any] | None = None,
    plugins: dict[str, Any] | None = None,
) -> Any:
    def mapper_at(location: str) -> Any:
        if mappers is None or location not in mappers:
            raise ValueError(f"no partition mapper was built at {location}")
        return mappers[location]

    def plugin_at(location: str) -> Any:
        if plugins is None or location not in plugins:
            raise AssertionError(f"Nothing should ask for a plugin timetable at {location}")
        return plugins[location]

    return build_timetable(schedule, dag_timezone=timezone, mapper_at=mapper_at, plugin_at=plugin_at)


def stored(schedule: Any, **kwargs: Any) -> dict[str, Any]:
    return encode_timetable(build(schedule, **kwargs))


def a_plugin_timetable(**kwargs: Any) -> Any:
    from airflow.serialization.decoders import decode_timetable

    return decode_timetable(encode_timetable(ScheduledRuntimePartitionTimetable(**kwargs)))


EVENT_DATES = ["2026-03-02T10:00:00+02:00", "2026-03-01T00:00:00Z", "2026-03-01T00:00:00.500-05:00"]

LEAF_CASES = [
    pytest.param(
        env(CronTriggerTimetable, expression="0 5 * * *", timezone="Europe/Amsterdam"),
        CronTriggerTimetable("0 5 * * *", "Europe/Amsterdam"),
        id="cron trigger",
    ),
    pytest.param(
        env(
            CronTriggerTimetable,
            expression="@daily",
            timezone="UTC",
            interval=3600,
            run_immediately=True,
        ),
        CronTriggerTimetable("@daily", "UTC", interval=datetime.timedelta(hours=1), run_immediately=True),
        id="cron trigger with interval and preset",
    ),
    pytest.param(
        env(CronTriggerTimetable, expression="*/5 * * * *", timezone="UTC", run_immediately=90.5),
        CronTriggerTimetable("*/5 * * * *", "UTC", run_immediately=datetime.timedelta(seconds=90.5)),
        id="cron trigger run immediately within a duration",
    ),
    pytest.param(
        env(CronTriggerTimetable, expression="@hourly", timezone="UTC", interval=None, run_immediately=None),
        CronTriggerTimetable("@hourly", "UTC"),
        id="cron trigger with null arguments",
    ),
    pytest.param(
        env(CronDataIntervalTimetable, expression="@weekly", timezone="Asia/Tokyo"),
        CronDataIntervalTimetable("@weekly", "Asia/Tokyo"),
        id="cron data interval",
    ),
    pytest.param(
        env(
            CronPartitionTimetable,
            cron="0 * * * *",
            timezone="UTC",
            run_offset=-1,
            run_immediately=False,
            key_format="%Y-%m-%d",
        ),
        CronPartitionTimetable("0 * * * *", timezone="UTC", run_offset=-1, key_format="%Y-%m-%d"),
        id="cron partition",
    ),
    pytest.param(
        env(CronPartitionTimetable, cron="0 * * * *", timezone="UTC"),
        CronPartitionTimetable("0 * * * *", timezone="UTC"),
        id="cron partition defaults",
    ),
    pytest.param(
        env(
            MultipleCronTriggerTimetable,
            crons=["0 1 * * *", "@daily"],
            timezone="UTC",
            interval=60,
            run_immediately=True,
        ),
        MultipleCronTriggerTimetable(
            "0 1 * * *",
            "@daily",
            timezone="UTC",
            interval=datetime.timedelta(minutes=1),
            run_immediately=True,
        ),
        id="multiple crons",
    ),
    pytest.param(
        env(DeltaDataIntervalTimetable, delta=86400),
        DeltaDataIntervalTimetable(datetime.timedelta(days=1)),
        id="delta data interval",
    ),
    pytest.param(
        env(DeltaTriggerTimetable, delta=1800, interval=600),
        DeltaTriggerTimetable(datetime.timedelta(minutes=30), interval=datetime.timedelta(minutes=10)),
        id="delta trigger",
    ),
    pytest.param(
        env(DeltaTriggerTimetable, delta=0.5),
        DeltaTriggerTimetable(datetime.timedelta(seconds=0.5)),
        id="delta trigger with a fraction of a second",
    ),
    pytest.param(
        env(EventsTimetable, event_dates=EVENT_DATES, restrict_to_events=True, description="Matches"),
        EventsTimetable(
            [pendulum.instance(datetime.datetime.fromisoformat(date)) for date in EVENT_DATES],
            restrict_to_events=True,
            description="Matches",
        ),
        id="events",
    ),
    pytest.param(env(EventsTimetable, event_dates=[]), EventsTimetable([]), id="no events"),
    pytest.param(env(OnceTimetable), OnceTimetable(), id="once"),
    pytest.param(env(ContinuousTimetable), ContinuousTimetable(), id="continuous"),
    pytest.param(env(NullTimetable), NullTimetable(), id="null timetable"),
    pytest.param(env(PartitionedAtRuntime), PartitionedAtRuntime(), id="partitioned at runtime"),
    pytest.param({"__type": PATHS[OnceTimetable]}, OnceTimetable(), id="no arguments key"),
]


class TestBuildLeafTimetable:
    @pytest.mark.parametrize(("sent", "expected"), LEAF_CASES)
    def test_a_built_in_is_stored_as_a_python_dag_stores_it(self, sent, expected):
        assert stored(sent) == encode_timetable(expected)

    def test_the_events_are_sorted_and_keep_their_offsets(self):
        timetable = build(env(EventsTimetable, event_dates=EVENT_DATES))

        assert [date.isoformat() for date in timetable.event_dates] == [
            "2026-03-01T00:00:00+00:00",
            "2026-03-01T00:00:00.500000-05:00",
            "2026-03-02T10:00:00+02:00",
        ]

    def test_every_leaf_built_in_has_a_case(self):
        covered = {case.values[0]["__type"] for case in LEAF_CASES}

        assert {path for path in PATHS.values() if path not in ASSET_TIMETABLES} == covered


class TestBuildScheduleString:
    @pytest.mark.parametrize(
        "schedule",
        ["@daily", "@hourly", "@weekly", "@monthly", "@quarterly", "@yearly", "0 5 * * 1-5", "*/10 * * * *"],
    )
    @pytest.mark.parametrize("data_intervals", ["False", "True"])
    def test_a_cron_expression_is_the_timetable_a_python_dag_gets(self, schedule, data_intervals):
        with conf_vars({("scheduler", "create_cron_data_intervals"): data_intervals}):
            expected = (
                CronDataIntervalTimetable(schedule, UTC)
                if data_intervals == "True"
                else CronTriggerTimetable(schedule, timezone=UTC)
            )

            assert stored(schedule) == encode_timetable(expected)

    @pytest.mark.parametrize(
        ("schedule", "expected"),
        [
            pytest.param(None, NullTimetable(), id="none"),
            pytest.param("@once", OnceTimetable(), id="once"),
            pytest.param("@continuous", ContinuousTimetable(), id="continuous"),
        ],
    )
    def test_a_schedule_without_a_cadence_is_the_timetable_a_python_dag_gets(self, schedule, expected):
        assert stored(schedule) == encode_timetable(expected)

    def test_the_timezone_of_the_dag_is_the_one_of_the_cron_expression(self):
        timezone = pendulum.timezone("Europe/Amsterdam")

        with conf_vars({("scheduler", "create_cron_data_intervals"): "False"}):
            assert stored("0 5 * * *", timezone=timezone) == encode_timetable(
                CronTriggerTimetable("0 5 * * *", timezone=timezone)
            )
            assert stored("0 5 * * *", timezone=timezone)["__var"]["timezone"] == "Europe/Amsterdam"

    @pytest.mark.parametrize("schedule", ["@once", "@continuous"])
    def test_the_data_interval_setting_does_not_change_a_schedule_without_a_cadence(self, schedule):
        with conf_vars({("scheduler", "create_cron_data_intervals"): "True"}):
            assert stored(schedule)["__type"].endswith(("OnceTimetable", "ContinuousTimetable"))

    @pytest.mark.parametrize("schedule", [5, True, [], ["@daily"]])
    def test_a_schedule_that_is_not_a_string_null_or_an_envelope_is_refused(self, schedule):
        with pytest.raises(ValueError, match="Invalid timetable at /timetable: expected an object"):
            build(schedule)


class TestBuildAssetTimetable:
    A, B, C = asset("a"), asset("b"), asset("c")

    @pytest.mark.parametrize(
        ("sent", "expected"),
        [
            pytest.param(
                env(AssetTriggeredTimetable, assets=A), AssetTriggeredTimetable(Asset("a")), id="one asset"
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets={"__type": "asset_any", "objects": [A, B]}),
                AssetTriggeredTimetable(Asset("a") | Asset("b")),
                id="any",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets={"__type": "asset_all", "objects": [A, B]}),
                AssetTriggeredTimetable(Asset("a") & Asset("b")),
                id="all",
            ),
            pytest.param(
                env(
                    AssetTriggeredTimetable,
                    assets={
                        "__type": "asset_any",
                        "objects": [{"__type": "asset_all", "objects": [A, B]}, C],
                    },
                ),
                AssetTriggeredTimetable((Asset("a") & Asset("b")) | Asset("c")),
                id="nested",
            ),
            pytest.param(
                env(
                    AssetTriggeredTimetable,
                    assets={
                        "__type": "asset_any",
                        "objects": [
                            {"__type": "asset_alias", "name": "al", "group": "asset"},
                            {"__type": "asset_ref", "name": "ref"},
                            {"__type": "asset_ref", "uri": "ref://uri"},
                        ],
                    },
                ),
                AssetTriggeredTimetable(
                    AssetAlias("al") | Asset.ref(name="ref") | Asset.ref(uri="ref://uri")
                ),
                id="alias and references",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets=A, batch_asset_events=True),
                AssetTriggeredTimetable(Asset("a"), batch_asset_events=True),
                id="batch explicit",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets=asset("a", extra={"k": [1, {"n": None}]}, group="g")),
                AssetTriggeredTimetable(Asset("a", extra={"k": [1, {"n": None}]}, group="g")),
                id="group and extra",
            ),
            pytest.param(
                env(
                    AssetOrTimeSchedule,
                    assets=A,
                    timetable=env(CronTriggerTimetable, expression="@daily", timezone="UTC"),
                ),
                AssetOrTimeSchedule(assets=Asset("a"), timetable=CronTriggerTimetable("@daily", "UTC")),
                id="asset or time",
            ),
            pytest.param(
                env(
                    AssetOrTimeSchedule,
                    assets={"__type": "asset_all", "objects": [A, B]},
                    timetable=env(DeltaTriggerTimetable, delta=3600),
                    batch_asset_events=True,
                ),
                AssetOrTimeSchedule(
                    assets=Asset("a") & Asset("b"),
                    timetable=DeltaTriggerTimetable(datetime.timedelta(hours=1)),
                    batch_asset_events=True,
                ),
                id="asset or time with all and batching",
            ),
            pytest.param(
                env(
                    AssetAndTimeSchedule,
                    assets={"__type": "asset_all", "objects": [A, B]},
                    timetable=env(CronDataIntervalTimetable, expression="@hourly", timezone="UTC"),
                ),
                AssetAndTimeSchedule(
                    assets=Asset("a") & Asset("b"), timetable=CronDataIntervalTimetable("@hourly", "UTC")
                ),
                id="asset and time",
            ),
        ],
    )
    def test_a_timetable_with_assets_is_stored_as_a_python_dag_stores_it(self, sent, expected):
        assert stored(sent) == encode_timetable(expected)

    @pytest.mark.parametrize(
        ("assets", "expected_assets", "config", "batch"),
        [
            pytest.param(A, Asset("a"), "False", False, id="one asset"),
            pytest.param(A, Asset("a"), "True", True, id="one asset and the setting on"),
            pytest.param(
                {"__type": "asset_any", "objects": [A, B]}, Asset("a") | Asset("b"), "False", False, id="any"
            ),
            pytest.param(
                {"__type": "asset_all", "objects": [A, B]}, Asset("a") & Asset("b"), "False", True, id="all"
            ),
            pytest.param(
                {"__type": "asset_all", "objects": [A]}, AssetAll(Asset("a")), "False", False, id="all of one"
            ),
            pytest.param(
                {"__type": "asset_any", "objects": [{"__type": "asset_all", "objects": [A, B]}, C]},
                (Asset("a") & Asset("b")) | Asset("c"),
                "False",
                True,
                id="all nested in any",
            ),
        ],
    )
    def test_batching_defaults_as_it_does_for_a_python_dag(self, assets, expected_assets, config, batch):
        with conf_vars({("scheduler", "batch_asset_events"): config}):
            timetable = build(env(AssetTriggeredTimetable, assets=assets))

            assert timetable.batch_asset_events is batch
            assert stored(env(AssetTriggeredTimetable, assets=assets)) == encode_timetable(
                AssetTriggeredTimetable(expected_assets)
            )

    def test_batching_defaults_for_the_asset_and_time_timetables_too(self):
        cron = env(CronTriggerTimetable, expression="@daily", timezone="UTC")
        both = {"__type": "asset_all", "objects": [self.A, self.B]}

        assert build(env(AssetOrTimeSchedule, assets=both, timetable=cron)).batch_asset_events is True
        assert build(env(AssetOrTimeSchedule, assets=self.A, timetable=cron)).batch_asset_events is False

    @pytest.mark.parametrize(
        "sent",
        [
            pytest.param(
                env(
                    AssetTriggeredTimetable,
                    assets={"__type": "asset_all", "objects": [A, B]},
                    batch_asset_events=False,
                ),
                id="all",
            ),
            pytest.param(
                env(
                    AssetOrTimeSchedule,
                    assets={"__type": "asset_all", "objects": [A, B]},
                    timetable=env(OnceTimetable),
                    batch_asset_events=False,
                ),
                id="asset or time with all",
            ),
        ],
    )
    def test_no_batching_is_built_and_left_for_the_validation_to_refuse_where_python_refuses(self, sent):
        timetable = build(sent)

        assert timetable.batch_asset_events is False
        with pytest.raises(AirflowTimetableInvalid, match="Asset AND conditions require batch_asset_events"):
            timetable.validate()

    def test_a_watcher_keeps_the_trigger_an_earlier_step_built_for_it(self):
        watched = Asset(
            "incoming", watchers=[AssetWatcher(name="w", trigger=FileDeleteTrigger(filepath="/tmp/in"))]
        )

        sent = env(AssetTriggeredTimetable, assets=encode_asset_like(watched))

        assert sent["__kwargs"]["assets"]["watchers"][0]["trigger"]["classpath"].endswith("FileDeleteTrigger")
        assert stored(sent) == encode_timetable(AssetTriggeredTimetable(watched))

    def test_the_access_control_of_an_asset_is_kept(self):
        control = {"producer_teams": ["t"], "allow_global": False}
        sent = env(AssetTriggeredTimetable, assets={**self.A, "access_control": control})

        assert stored(sent)["__var"]["asset_condition"]["access_control"] == control


class TestBuildPartitionedAssetTimetable:
    A, B = asset("a"), asset("b")

    def test_the_mappers_that_an_earlier_step_built_are_the_ones_of_the_timetable(self):
        sent = env(
            PartitionedAssetTimetable,
            assets={"__type": "asset_all", "objects": [self.A, self.B]},
            default_mapper={"ignored": "the built mapper counts"},
            mappers=[[self.B, {"ignored": True}]],
        )
        built = {DEFAULT_MAPPER_AT: StartOfHourMapper(), FIRST_MAPPER_AT: StartOfDayMapper()}

        expected = PartitionedAssetTimetable(
            assets=Asset("a") & Asset("b"),
            partition_mapper_config={Asset("b"): StartOfDayMapper()},
            default_partition_mapper=StartOfHourMapper(),
        )
        assert stored(sent, mappers=built) == encode_timetable(expected)
        timetable = build(sent, mappers=built)
        assert isinstance(timetable.default_partition_mapper, CorePartitionMapper)
        assert all(
            isinstance(mapper, CorePartitionMapper) for mapper in timetable.partition_mapper_config.values()
        )

    def test_a_schedule_without_mappers_has_the_identity_mapper_for_every_asset(self):
        sent = env(PartitionedAssetTimetable, assets=self.A)

        assert stored(sent) == encode_timetable(PartitionedAssetTimetable(assets=Asset("a")))
        assert stored(sent)["__var"]["default_partition_mapper"] == encode_partition_mapper(IdentityMapper())

    def test_a_mapper_of_a_plugin_is_taken_as_it_was_decoded(self):
        plugin_mapper = PrefixStripMapper("eu", separator="/")
        sent = env(PartitionedAssetTimetable, assets=self.A, default_mapper={}, mappers=[[self.A, {}]])
        built = {DEFAULT_MAPPER_AT: plugin_mapper, FIRST_MAPPER_AT: plugin_mapper}

        timetable = build(sent, mappers=built)

        assert encode_partition_mapper(timetable.default_partition_mapper) == encode_partition_mapper(
            plugin_mapper
        )
        [(key, mapper)] = timetable.partition_mapper_config.items()
        assert key.name == "a"
        assert isinstance(mapper, PrefixStripMapper)

    @pytest.mark.parametrize("config", ["False", "True"])
    def test_a_rollup_mapper_makes_the_timetable_batch_as_it_does_in_a_python_dag(self, config):
        rollup = RollupMapper(upstream_mapper=StartOfDayMapper(), window=DayWindow())
        sent = env(PartitionedAssetTimetable, assets=self.A, mappers=[[self.A, {}]])

        with conf_vars({("scheduler", "batch_asset_events"): config}):
            timetable = build(sent, mappers={FIRST_MAPPER_AT: rollup})

            assert timetable.batch_asset_events is True
            assert stored(sent, mappers={FIRST_MAPPER_AT: rollup}) == encode_timetable(
                PartitionedAssetTimetable(assets=Asset("a"), partition_mapper_config={Asset("a"): rollup})
            )

    def test_a_default_rollup_mapper_makes_the_timetable_batch_too(self):
        rollup = RollupMapper(upstream_mapper=StartOfDayMapper(), window=DayWindow())
        sent = env(PartitionedAssetTimetable, assets=self.A, default_mapper={})

        assert build(sent, mappers={DEFAULT_MAPPER_AT: rollup}).batch_asset_events is True

    def test_a_rollup_without_batching_is_built_and_left_for_the_validation_to_refuse(self):
        rollup = RollupMapper(upstream_mapper=StartOfDayMapper(), window=DayWindow())
        sent = env(PartitionedAssetTimetable, assets=self.A, default_mapper={}, batch_asset_events=False)

        timetable = build(sent, mappers={DEFAULT_MAPPER_AT: rollup})

        with pytest.raises(AirflowTimetableInvalid, match="Partition rollups require batch_asset_events"):
            timetable.validate()

    def test_a_mapper_that_no_step_built_is_an_error(self):
        sent = env(PartitionedAssetTimetable, assets=self.A, mappers=[[self.A, {}]])

        with pytest.raises(
            ValueError, match="no partition mapper was built at /timetable/__kwargs/mappers/0/1"
        ):
            build(sent)


class TestBuildNestedTimetable:
    CRON = env(CronTriggerTimetable, expression="@daily", timezone="UTC")

    def test_the_timetable_of_a_plugin_is_taken_as_it_was_decoded(self):
        inner = a_plugin_timetable(cron="0 5 * * *", timezone="UTC")
        sent = env(
            AssetOrTimeSchedule, assets=asset("a"), timetable=env(PLUGIN, cron="0 5 * * *", timezone="UTC")
        )

        timetable = build(sent, plugins={"/timetable/__kwargs/timetable": inner})

        assert stored(sent, plugins={"/timetable/__kwargs/timetable": inner}) == encode_timetable(
            AssetOrTimeSchedule(
                assets=Asset("a"), timetable=ScheduledRuntimePartitionTimetable("0 5 * * *", timezone="UTC")
            )
        )
        assert timetable.timetable is inner

    def test_a_timetable_that_takes_assets_cannot_be_nested(self):
        sent = env(
            AssetAndTimeSchedule,
            assets=asset("a"),
            timetable=env(AssetOrTimeSchedule, assets=asset("b"), timetable=self.CRON),
        )

        with pytest.raises(
            ValueError,
            match="Invalid timetable at /timetable/__kwargs/timetable: a timetable that takes assets",
        ):
            build(sent)

    def test_a_timetable_that_never_schedules_cannot_take_assets(self):
        sent = env(AssetOrTimeSchedule, assets=asset("a"), timetable=env(NullTimetable))

        with pytest.raises(
            ValueError, match="Invalid timetable at /timetable/__kwargs/timetable: a timetable that never"
        ):
            build(sent)

    @pytest.mark.parametrize(
        ("nested", "message"),
        [
            pytest.param(None, "timetable is required", id="null"),
            pytest.param("@daily", "expected an object with the import path", id="cron string"),
            pytest.param({"__type": "x", "__var": {}}, "unexpected key __var", id="stored form"),
        ],
    )
    def test_a_timetable_to_combine_with_assets_is_an_envelope(self, nested, message):
        sent = env(AssetAndTimeSchedule, assets=asset("a"), timetable=nested)

        with pytest.raises(ValueError, match=f"Invalid timetable at /timetable.*: .*{message}"):
            build(sent)


CRON = {"expression": "@daily", "timezone": "UTC"}
ASSET_OR_TIME = {"assets": asset("a"), "timetable": env(OnceTimetable)}


class TestBuildErrors:
    @pytest.mark.parametrize(
        ("sent", "message"),
        [
            pytest.param(
                env(CronTriggerTimetable, timezone="UTC"), "expression is required", id="expression"
            ),
            pytest.param(
                env(CronTriggerTimetable, expression="@daily"), "timezone is required", id="timezone"
            ),
            pytest.param(
                env(CronTriggerTimetable, expression=5, timezone="UTC"),
                "expression must be a string",
                id="expression type",
            ),
            pytest.param(
                env(CronTriggerTimetable, expression="@daily", timezone="Not/AZone"),
                "timezone must be a timezone name, got 'Not/AZone'",
                id="timezone name",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, other=1), "unexpected argument 'other'", id="other"
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, interval="5"),
                "interval must be a number of seconds",
                id="interval string",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, interval=True),
                "interval must be a number of seconds",
                id="interval boolean",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, interval=float("nan")),
                "interval must be a number of seconds",
                id="interval not a number",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, interval=float("inf")),
                "interval must be a number of seconds",
                id="interval infinite",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, interval=1e20), "interval is too large", id="interval huge"
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, run_immediately="yes"),
                "run_immediately must be true, false or a number of seconds",
                id="run immediately",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, run_immediately=float("nan")),
                "run_immediately must be true, false or a number of seconds",
                id="run immediately not a number",
            ),
            pytest.param(
                env(CronPartitionTimetable, cron="@daily", timezone="UTC", run_offset=1.5),
                "run_offset must be an integer",
                id="run offset",
            ),
            pytest.param(
                env(CronPartitionTimetable, cron="@daily", timezone="UTC", run_offset=True),
                "run_offset must be an integer",
                id="run offset boolean",
            ),
            pytest.param(
                env(CronPartitionTimetable, timezone="UTC"), "cron is required", id="partition cron"
            ),
            pytest.param(
                env(MultipleCronTriggerTimetable, crons=[], timezone="UTC"),
                "crons must be a list of at least one cron expression",
                id="no crons",
            ),
            pytest.param(
                env(MultipleCronTriggerTimetable, crons="@daily", timezone="UTC"),
                "crons must be a list of at least one cron expression",
                id="crons string",
            ),
            pytest.param(
                env(MultipleCronTriggerTimetable, crons=["@daily", 1], timezone="UTC"),
                "crons must be a list of at least one cron expression",
                id="crons not strings",
            ),
            pytest.param(env(MultipleCronTriggerTimetable, timezone="UTC"), "crons is required", id="crons"),
            pytest.param(env(DeltaTriggerTimetable), "delta is required", id="delta"),
            pytest.param(
                env(DeltaDataIntervalTimetable, delta="1h"),
                "delta must be a number of seconds",
                id="delta string",
            ),
            pytest.param(env(EventsTimetable), "event_dates is required", id="events"),
            pytest.param(
                env(EventsTimetable, event_dates="2026-03-01T00:00:00Z"),
                "event_dates must be a list of ISO 8601 strings with an offset",
                id="events not a list",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=["2026-03-01T00:00:00"]),
                "event_dates must hold ISO 8601 strings with an offset, got '2026-03-01T00:00:00'",
                id="event without offset",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=["tomorrow"]),
                "event_dates must hold ISO 8601 strings with an offset, got 'tomorrow'",
                id="event not a date",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=[1767225600]),
                "event_dates must hold ISO 8601 strings with an offset, got 1767225600",
                id="event number",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=[], presorted=True),
                "unexpected argument 'presorted'",
                id="presorted",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=[], restrict_to_events="yes"),
                "restrict_to_events must be true or false",
                id="restrict",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=[], description=3),
                "description must be a string",
                id="description",
            ),
            pytest.param(env(OnceTimetable, n=1), "unexpected argument 'n'", id="once with arguments"),
            pytest.param(
                env(AssetTriggeredTimetable), "assets is required", id="asset timetable without assets"
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets="a"),
                "assets must be an asset, an alias, a reference or a condition of them",
                id="assets not an object",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets={"__type": "asset_alias", "name": "al"}),
                "assets is not an asset condition: KeyError('group')",
                id="alias without a group",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets={"__type": "asset", "name": "a"}),
                "assets is not an asset condition: KeyError('uri')",
                id="asset not completed",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets={"__type": "other"}),
                "assets is not an asset condition: ValueError(\"deserialization not implemented for DAT 'other'\")",
                id="asset type",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets={"__type": "asset_any", "objects": ["a"]}),
                "assets is not an asset condition",
                id="condition of strings",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets=asset("a"), batch_asset_events="yes"),
                "batch_asset_events must be true or false",
                id="batch",
            ),
            pytest.param(
                env(AssetAndTimeSchedule, **ASSET_OR_TIME, batch_asset_events=True),
                "unexpected argument 'batch_asset_events'",
                id="batch for asset and time",
            ),
            pytest.param(
                env(AssetOrTimeSchedule, **ASSET_OR_TIME, mappers=[]),
                "unexpected argument 'mappers'",
                id="mappers for asset or time",
            ),
            pytest.param(
                env(AssetOrTimeSchedule, assets=asset("a")), "timetable is required", id="asset or time alone"
            ),
            pytest.param(
                env(PartitionedAssetTimetable, assets=asset("a"), mappers={"a": 1}),
                "mappers must be a list of [asset, mapper] pairs",
                id="mappers not a list",
            ),
            pytest.param(
                env(PartitionedAssetTimetable, assets=asset("a"), mappers=[[asset("a")]]),
                "mappers must be a list of [asset, mapper] pairs",
                id="mapper pair too short",
            ),
            pytest.param(
                env(PartitionedAssetTimetable, assets=asset("a"), mappers=[[{"__type": "asset_alias"}, {}]]),
                "mappers/0/0 is not an asset condition",
                id="mapper asset",
            ),
            pytest.param(
                env(PartitionedAssetTimetable, assets=asset("a"), mappers=[], other=1),
                "unexpected argument 'other'",
                id="other argument of partitioned",
            ),
        ],
    )
    def test_an_envelope_that_is_not_what_an_sdk_writes_is_an_error_naming_what_is_wrong(self, sent, message):
        sent = {**sent}
        with pytest.raises(ValueError, match=f"^Invalid timetable at /timetable: .*{_escape(message)}"):
            build(sent, mappers={})

    @pytest.mark.parametrize(
        ("sent", "message"),
        [
            pytest.param(3, "expected an object with the import path of its class as '__type'", id="number"),
            pytest.param({}, "expected an object with the import path of its class as '__type'", id="empty"),
            pytest.param({"__type": ""}, "expected an object with the import path", id="empty path"),
            pytest.param({"__type": 3}, "expected an object with the import path", id="path number"),
            pytest.param(
                {"__type": PATHS[OnceTimetable], "extra": 1}, "unexpected key extra", id="extra key"
            ),
            pytest.param(
                {"__type": PATHS[OnceTimetable], "__kwargs": []},
                "'__kwargs' must be an object",
                id="kwargs list",
            ),
        ],
    )
    def test_a_value_that_is_not_an_envelope_is_an_error(self, sent, message):
        with pytest.raises(ValueError, match=f"^Invalid timetable at /timetable: {_escape(message)}"):
            build(sent)

    def test_an_error_of_a_nested_timetable_names_where_it_sits(self):
        sent = env(
            AssetOrTimeSchedule, assets=asset("a"), timetable=env(CronTriggerTimetable, expression="@daily")
        )

        with pytest.raises(
            ValueError, match="^Invalid timetable at /timetable/__kwargs/timetable: timezone is required"
        ):
            build(sent)

    def test_an_error_of_the_constructor_is_an_error_of_its_envelope(self):
        with patch.object(
            CronTriggerTimetable, "__init__", autospec=True, side_effect=ValueError("not built")
        ):
            with pytest.raises(ValueError, match="^Invalid timetable at /timetable: not built$"):
                build(env(CronTriggerTimetable, **CRON))


def _escape(message: str) -> str:
    return re.escape(message)


class TestIterPluginTimetables:
    def test_a_timetable_that_is_not_a_built_in_is_a_plugin_timetable(self):
        refs = list(iter_plugin_timetables(env(PLUGIN, cron="@daily", timezone="UTC")))

        assert refs == [
            PluginTimetableRef(
                location="/timetable", import_path=PLUGIN, kwargs={"cron": "@daily", "timezone": "UTC"}
            )
        ]

    def test_a_timetable_without_arguments_has_none(self):
        [ref] = iter_plugin_timetables({"__type": PLUGIN})

        assert ref.kwargs == {}

    @pytest.mark.parametrize("builder", [AssetOrTimeSchedule, AssetAndTimeSchedule])
    def test_a_plugin_timetable_is_found_in_the_timetable_that_combines_it_with_assets(self, builder):
        sent = env(builder, assets=asset("a"), timetable=env(PLUGIN, cron="@daily"))

        assert [(ref.location, ref.import_path) for ref in iter_plugin_timetables(sent)] == [
            ("/timetable/__kwargs/timetable", PLUGIN)
        ]

    def test_built_ins_have_no_plugin_timetable(self):
        cases = [case.values[0] for case in LEAF_CASES]
        cases += [
            env(AssetTriggeredTimetable, assets=asset("a")),
            env(PartitionedAssetTimetable, assets=asset("a")),
        ]
        cases += [env(AssetOrTimeSchedule, assets=asset("a"), timetable=env(OnceTimetable))]

        assert [ref for case in cases for ref in iter_plugin_timetables(case)] == []

    @pytest.mark.parametrize(
        "schedule",
        [
            pytest.param("@daily", id="string"),
            pytest.param(None, id="null"),
            pytest.param({"__type": PLUGIN, "__var": {"cron": "@daily"}}, id="stored form"),
        ],
    )
    def test_a_schedule_that_is_not_an_envelope_in_the_sdk_form_has_none(self, schedule):
        assert list(iter_plugin_timetables(schedule)) == []

    def test_a_missing_timetable_to_combine_has_none_for_the_build_to_refuse(self):
        assert list(iter_plugin_timetables(env(AssetOrTimeSchedule, assets=asset("a")))) == []

    def test_an_envelope_that_is_not_the_shape_an_sdk_writes_is_an_error(self):
        with pytest.raises(ValueError, match="^Invalid timetable at /timetable: expected an object"):
            list(iter_plugin_timetables(3))
        with pytest.raises(ValueError, match="^Invalid timetable at /timetable/__kwargs/timetable: expected"):
            list(iter_plugin_timetables(env(AssetOrTimeSchedule, assets=asset("a"), timetable=3)))


class TestIsStoredForm:
    @pytest.mark.parametrize(
        ("schedule", "is_stored"),
        [
            pytest.param({"__type": PATHS[OnceTimetable], "__var": {}}, True, id="envelope"),
            pytest.param(env(OnceTimetable), False, id="sdk form"),
            pytest.param("@daily", False, id="string"),
            pytest.param(None, False, id="null"),
        ],
    )
    def test_only_the_stored_envelope_is_the_stored_form(self, schedule, is_stored):
        assert is_stored_form(schedule) is is_stored


def test_the_built_ins_that_take_assets_are_the_four_asset_timetables():
    assert {
        PATHS[cls]
        for cls in (
            AssetTriggeredTimetable,
            AssetOrTimeSchedule,
            AssetAndTimeSchedule,
            PartitionedAssetTimetable,
        )
    } == ASSET_TIMETABLES
