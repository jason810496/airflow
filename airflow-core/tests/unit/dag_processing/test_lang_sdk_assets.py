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
"""How the Lang SDK Dag processor gives the assets of a Dag the stored form a Python Dag's have."""

from __future__ import annotations

import copy
import datetime
import json
import selectors
import socket
import uuid
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, BinaryIO
from unittest.mock import MagicMock, patch
from urllib.parse import SplitResult

import pendulum
import pytest
import structlog
from sqlalchemy import select
from structlog.typing import FilteringBoundLogger

from airflow.dag_processing import lang_sdk_processor
from airflow.dag_processing.collection import AssetModelOperation
from airflow.dag_processing.lang_sdk_processor import LangSDKDagFileProcessorProcess
from airflow.dag_processing.post_parse import (
    PostParseContext,
    collect_requests,
    read_replies,
    steps as post_parse_steps,
)
from airflow.dag_processing.post_parse.assets import iter_declared_assets, iter_watcher_triggers
from airflow.dag_processing.post_parse.builders import PARTITIONED_ASSET_TIMETABLE
from airflow.dag_processing.post_parse.steps import BuildPartitionMappers, DeriveDagDependencies
from airflow.dag_processing.processor import DagFileParseRequest, DagFileParsingResult
from airflow.example_dags.plugins.custom_partition_mapper import PrefixStripMapper
from airflow.example_dags.plugins.custom_partition_timetable import ScheduledRuntimePartitionTimetable
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.triggers.file import FileDeleteTrigger, FileTrigger
from airflow.sdk import (
    DAG,
    Asset,
    AssetAlias,
    AssetAndTimeSchedule,
    AssetOrTimeSchedule,
    AssetWatcher,
    BaseOperator,
    ChainMapper,
    CronDataIntervalTimetable,
    CronTriggerTimetable,
    DayWindow,
    DeltaTriggerTimetable,
    EventsTimetable,
    FixedKeyMapper,
    MinimumCount,
    MultipleCronTriggerTimetable,
    PartitionedAssetTimetable,
    RollupMapper,
    SegmentWindow,
    StartOfDayMapper,
    StartOfHourMapper,
)
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuildPartitionMapperRef,
    BuildTimetableRef,
    NormalizedAssetUri,
    ParseReplies,
    ResolveParseRequests,
    resolve,
)
from airflow.sdk.definitions.timetables.assets import AssetTriggeredTimetable
from airflow.sdk.definitions.timetables.simple import ContinuousTimetable, OnceTimetable
from airflow.sdk.execution_time.supervisor import PsutilTracker
from airflow.serialization.encoders import encode_asset_like, encode_partition_mapper, encode_timetable
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG

from tests_common.test_utils.config import conf_vars
from unit.dag_processing.fake_lang_sdk import (
    FakeCoordinator,
    fake_coordinator,
    play_runtime,
    write_native_file,
)

BUNDLE_NAME = "testing"


class InProcessSidecar:
    """Stands in for ``SidecarClient``, and answers a call at once with the real handlers of the parse job."""

    instances: list[InProcessSidecar] = []

    def __init__(self, **kwargs: Any):
        self.calls: list[ResolveParseRequests] = []
        InProcessSidecar.instances.append(self)

    def call(self, call: ResolveParseRequests, finish: Callable[..., None]) -> None:
        self.calls.append(call)
        finish(resolve(call, SidecarContext()))

    def check_deadlines(self) -> None:
        pass

    def close(self) -> None:
        pass


def _make_process() -> LangSDKDagFileProcessorProcess:
    return LangSDKDagFileProcessorProcess(
        id=uuid.uuid4(),
        pid=1,
        process=MagicMock(spec=PsutilTracker),
        logger_filehandle=MagicMock(spec=BinaryIO),
        stdin=MagicMock(spec=socket.socket),
        process_log=MagicMock(spec=FilteringBoundLogger),
        selector=MagicMock(spec=selectors.BaseSelector),
        bundle_name=BUNDLE_NAME,
        dag_file_rel_path="dag.native",
        listeners={},
        parse_request=DagFileParseRequest(
            file="/b/dag.native", bundle_path=Path("/b"), bundle_name=BUNDLE_NAME
        ),
    )


def _parse(*dags: LazyDeserializedDAG) -> LangSDKDagFileProcessorProcess:
    InProcessSidecar.instances = []
    proc = _make_process()
    with patch.object(lang_sdk_processor, "SidecarClient", InProcessSidecar):
        proc._handle_request(
            DagFileParsingResult(fileloc="/b/dag.native", serialized_dags=list(dags)),
            MagicMock(spec=FilteringBoundLogger),
            1,
        )
        proc._poll_exchange()
    return proc


def _python_dag(
    dag_id: str, *, schedule: Any = None, outlets: Sequence[Any] = (), inlets: Sequence[Any] = ()
) -> DAG:
    with DAG(dag_id, schedule=schedule) as dag:
        BaseOperator(task_id="produce", outlets=list(outlets), inlets=list(inlets))
    return dag


def _sdk_dag(dag: DAG) -> LazyDeserializedDAG:
    """Return what a Lang SDK sends for *dag*: the serialized Dag without the dependencies the processor derives."""
    data = DagSerialization.to_dict(dag)
    data["dag"]["dag_dependencies"] = []
    return LazyDeserializedDAG(data=data)


def _outlet(dag: LazyDeserializedDAG, index: int = 0) -> dict[str, Any]:
    return dag.data["dag"]["tasks"][0]["__var"]["outlets"][index]["__var"]


def _stored(proc: LangSDKDagFileProcessorProcess, dag_id: str) -> dict[str, Any]:
    assert proc.parsing_result is not None
    [dag] = [dag for dag in proc.parsing_result.serialized_dags if dag.dag_id == dag_id]
    return dag.data["dag"]


def _outlet_key(proc: LangSDKDagFileProcessorProcess, dag_id: str) -> tuple[str, str]:
    fields = _stored(proc, dag_id)["tasks"][0]["__var"]["outlets"][0]["__var"]
    return fields["name"], fields["uri"]


class TestNormalizeAssets:
    @pytest.mark.parametrize(
        "sent",
        [
            pytest.param({"uri": "HTTP://example.com/a/?b=2&a=1"}, id="uri only"),
            pytest.param({"name": "orders"}, id="name only"),
            pytest.param({"name": "orders/daily"}, id="name only with a slash"),
            pytest.param({"name": "orders", "uri": "GS://b/orders/"}, id="name and uri"),
            pytest.param({"uri": "x-custom://Anything/"}, id="x- scheme"),
            pytest.param({"uri": "file:///tmp/orders/"}, id="file scheme"),
            pytest.param({"uri": "gs://b/orders/?z=1&a=2#top"}, id="query and fragment"),
        ],
    )
    def test_an_asset_gets_the_name_and_uri_a_python_asset_gets(self, sent):
        dag = _sdk_dag(_python_dag("producer", outlets=[Asset("orders")]))
        fields = _outlet(dag)
        del fields["name"], fields["uri"]
        fields.update(sent)

        proc = _parse(dag)

        expected = Asset(**sent)
        assert proc.parsing_result.import_errors is None
        assert _outlet_key(proc, "producer") == (expected.name, expected.uri)

    def test_a_uri_only_asset_keeps_its_raw_uri_as_its_name(self):
        dag = _sdk_dag(_python_dag("producer", outlets=[Asset("orders")]))
        fields = _outlet(dag)
        del fields["name"]
        fields["uri"] = "gs://b/orders/"

        proc = _parse(dag)

        assert _outlet_key(proc, "producer") == ("gs://b/orders/", "gs://b/orders")

    def test_every_place_an_asset_appears_is_normalized(self):
        inbound, outbound, scheduled = Asset("in"), Asset("out"), Asset("scheduled")
        paired = Asset("paired")
        dag = _sdk_dag(
            _python_dag(
                "consumer",
                schedule=PartitionedAssetTimetable(
                    assets=scheduled & paired,
                    partition_mapper_config={paired: StartOfDayMapper()},
                    default_partition_mapper=StartOfDayMapper(),
                ),
                inlets=[inbound],
                outlets=[outbound],
            )
        )
        raw = {"in": "gs://b/in/", "out": "gs://b/out/", "scheduled": "gs://b/s/", "paired": "gs://b/p/"}
        for location in iter_declared_assets(dag.data["dag"]):
            location.fields["uri"] = raw[location.fields["name"]]

        proc = _parse(dag)

        stored = _stored(proc, "consumer")
        timetable = stored["timetable"]["__var"]
        task = stored["tasks"][0]["__var"]
        assert [o["uri"] for o in timetable["asset_condition"]["objects"]] == ["gs://b/s", "gs://b/p"]
        assert timetable["partition_mapper_config"][0][0]["uri"] == "gs://b/p"
        assert task["inlets"][0]["__var"]["uri"] == "gs://b/in"
        assert task["outlets"][0]["__var"]["uri"] == "gs://b/out"

    def test_the_asset_condition_of_a_schedule_that_also_has_a_timetable_is_normalized(self):
        dag = _sdk_dag(
            _python_dag(
                "mixed",
                schedule=AssetOrTimeSchedule(
                    assets=Asset("a") | Asset("b"),
                    timetable=CronTriggerTimetable("0 0 * * *", timezone="UTC"),
                ),
            )
        )
        for asset in iter_declared_assets(dag.data["dag"]):
            asset.fields["uri"] = f"gs://B/{asset.fields['name']}/"

        proc = _parse(dag)

        objects = _stored(proc, "mixed")["timetable"]["__var"]["asset_condition"]["objects"]
        assert [o["uri"] for o in objects] == ["gs://B/a", "gs://B/b"]

    def test_the_outlets_of_a_mapped_task_are_normalized(self):
        with DAG("mapped", schedule=None) as python_dag:
            BashOperator.partial(task_id="produce", outlets=[Asset("orders")]).expand(bash_command=["a", "b"])
        dag = _sdk_dag(python_dag)
        fields = dag.data["dag"]["tasks"][0]["__var"]["partial_kwargs"]["outlets"][0]["__var"]
        fields["uri"] = "gs://b/orders/"

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        [request] = InProcessSidecar.instances[0].calls[0].requests
        assert request.location == "/tasks/0/__var/partial_kwargs/outlets/0/__var/uri"
        stored = _stored(proc, "mapped")["tasks"][0]["__var"]["partial_kwargs"]["outlets"][0]["__var"]
        assert stored["uri"] == "gs://b/orders"

    def test_the_asset_rows_are_the_ones_a_python_dag_gets(self):
        python_dag = _python_dag(
            "pipeline",
            schedule=[Asset("a", "gs://b/a")],
            outlets=[Asset("a", "gs://b/a"), Asset("c", "gs://b/c")],
            inlets=[Asset("d", "gs://b/d")],
        )
        expected = AssetModelOperation.collect(
            {"pipeline": LazyDeserializedDAG(data=DagSerialization.to_dict(python_dag))}
        )
        dag = _sdk_dag(python_dag)
        for asset in iter_declared_assets(dag.data["dag"]):
            asset.fields["uri"] = f"GS://b/{asset.fields['name']}/"

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        actual = AssetModelOperation.collect({d.dag_id: d for d in proc.parsing_result.serialized_dags})
        assert set(actual.assets) == {("a", "gs://b/a"), ("c", "gs://b/c"), ("d", "gs://b/d")}
        assert actual.assets == expected.assets
        assert actual.schedule_asset_references == expected.schedule_asset_references
        assert actual.outlet_references == expected.outlet_references
        assert actual.inlet_references == expected.inlet_references

    def test_a_reference_and_an_alias_keep_what_they_are(self):
        dag = _sdk_dag(
            _python_dag(
                "refs",
                schedule=[Asset.ref(uri="GS://b/raw/"), AssetAlias("daily")],
                outlets=[Asset.ref(uri="GS://b/out/"), AssetAlias("exports")],
            )
        )

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert InProcessSidecar.instances == []
        stored = _stored(proc, "refs")
        assert stored["timetable"]["__var"]["asset_condition"]["objects"] == [
            {"__type": "asset_ref", "uri": "GS://b/raw/"},
            {"__type": "asset_alias", "name": "daily", "group": "asset"},
        ]
        assert [o["__type"] for o in stored["tasks"][0]["__var"]["outlets"]] == ["asset_ref", "asset_alias"]

    def test_the_group_and_extra_a_python_asset_defaults_are_filled(self):
        dag = _sdk_dag(_python_dag("producer", outlets=[Asset("orders", extra={"keep": "me"})]))
        fields = _outlet(dag)
        fields["uri"] = "gs://b/orders/"
        del fields["group"]
        fields["extra"] = None
        second = {"__type": "asset", "__var": {"name": "plain", "extra": {"keep": "me"}}}
        dag.data["dag"]["tasks"][0]["__var"]["outlets"].append(second)

        proc = _parse(dag)

        [first, plain] = [o["__var"] for o in _stored(proc, "producer")["tasks"][0]["__var"]["outlets"]]
        assert (first["group"], first["extra"]) == ("asset", {})
        assert (plain["group"], plain["extra"], plain["uri"]) == ("asset", {"keep": "me"}, "plain")

    def test_what_an_asset_holds_besides_its_key_is_kept(self):
        dag = _sdk_dag(_python_dag("producer", outlets=[Asset("orders", group="sales")]))
        fields = _outlet(dag)
        fields["watchers"] = []
        fields["access_control"] = {"producer_teams": ["a"]}

        proc = _parse(dag)

        stored = _stored(proc, "producer")["tasks"][0]["__var"]["outlets"][0]["__var"]
        assert (stored["group"], stored["watchers"], stored["access_control"]) == (
            "sales",
            [],
            {"producer_teams": ["a"]},
        )

    def test_the_same_uri_in_many_places_and_dags_is_one_request(self):
        dags = []
        for dag_id in ("north", "south"):
            dag = _sdk_dag(
                _python_dag(
                    dag_id,
                    schedule=[Asset("a"), Asset("b")],
                    inlets=[Asset("a")],
                    outlets=[Asset("a"), Asset("b")],
                )
            )
            for asset in iter_declared_assets(dag.data["dag"]):
                asset.fields["uri"] = "gs://b/k/" if asset.fields["name"] == "a" else "gs://b/j/"
            dags.append(dag)

        proc = _parse(*dags)

        [sidecar] = InProcessSidecar.instances
        [call] = sidecar.calls
        assert sorted(r.uri for r in call.requests) == ["gs://b/j/", "gs://b/k/"]
        assert proc.parsing_result.import_errors is None
        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["north", "south"]

    def test_no_sidecar_starts_for_a_dag_without_assets(self):
        proc = _parse(_sdk_dag(_python_dag("plain")))

        assert InProcessSidecar.instances == []
        assert proc.parsing_result.import_errors is None

    def test_a_uri_handler_of_a_provider_applies(self):
        def lowercase(parts: SplitResult) -> SplitResult:
            return parts._replace(netloc=parts.netloc.lower(), path=parts.path.lower())

        def handler(scheme: str):
            return lowercase if scheme == "lake" else None

        dag = _sdk_dag(_python_dag("producer", outlets=[Asset("orders")]))
        _outlet(dag)["uri"] = "lake://BUCKET/Orders/"

        with patch("airflow.sdk.definitions.asset._get_uri_normalizer", autospec=True, side_effect=handler):
            proc = _parse(dag)
            expected = Asset(name="orders", uri="lake://BUCKET/Orders/")

        assert _outlet_key(proc, "producer") == ("orders", "lake://bucket/orders")
        assert _outlet_key(proc, "producer") == (expected.name, expected.uri)

    @pytest.mark.parametrize(
        ("change", "message"),
        [
            pytest.param({"drop": ("name", "uri")}, "Asset requires either 'name' or 'uri'", id="no key"),
            pytest.param({"name": ""}, "Asset name cannot be empty", id="empty name"),
            pytest.param({"name": "  "}, "Asset name cannot be just whitespace", id="blank name"),
            pytest.param({"name": 5}, "Asset name must be a string", id="name not a string"),
            pytest.param({"name": "x" * 1501}, "Asset name cannot exceed 1500 characters", id="long name"),
            pytest.param({"name": "self"}, "prohibited name for asset: self", id="reserved name self"),
            pytest.param({"name": "context"}, "prohibited name for asset: context", id="reserved name"),
            pytest.param({"uri": 5}, "Asset uri must be a string", id="uri not a string"),
            pytest.param({"uri": ""}, "Asset uri cannot be empty", id="empty uri"),
            pytest.param(
                {"uri": "x-a://" + "a" * 1500}, "Asset uri cannot exceed 1500 characters", id="long uri"
            ),
            pytest.param({"group": "  "}, "Asset group cannot be just whitespace", id="blank group"),
            pytest.param({"group": 5}, "Asset group must be a string", id="group not a string"),
        ],
    )
    def test_an_invalid_asset_is_an_import_error_for_its_dag_only(self, change, message):
        bad = _sdk_dag(_python_dag("bad", outlets=[Asset("orders")]))
        fields = _outlet(bad)
        for key in change.get("drop", ()):
            del fields[key]
        fields.update({k: v for k, v in change.items() if k != "drop"})
        good = _sdk_dag(_python_dag("good", outlets=[Asset("orders")]))

        proc = _parse(bad, good)

        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": f"ValueError: Invalid asset at /tasks/0/__var/outlets/0/__var: {message}"
        }

    def test_the_scheme_airflow_is_an_import_error_for_its_dag_only(self):
        bad = _sdk_dag(_python_dag("bad", outlets=[Asset("orders")]))
        _outlet(bad)["uri"] = "airflow://reserved"
        good = _sdk_dag(_python_dag("good", outlets=[Asset("orders")]))

        proc = _parse(bad, good)

        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": "SidecarRequestFailed: Invalid asset at /tasks/0/__var/outlets/0/__var: "
            "ValueError: Asset scheme 'airflow' is reserved"
        }

    def test_an_asset_in_the_schedule_names_its_place_in_the_error(self):
        bad = _sdk_dag(_python_dag("bad", schedule=[Asset("a"), Asset("b")]))
        del bad.data["dag"]["timetable"]["__var"]["asset_condition"]["objects"][1]["name"]
        del bad.data["dag"]["timetable"]["__var"]["asset_condition"]["objects"][1]["uri"]

        proc = _parse(bad)

        assert proc.parsing_result.import_errors == {
            "dag.native": "ValueError: Invalid asset at /timetable/__var/asset_condition/objects/1: "
            "Asset requires either 'name' or 'uri'"
        }

    def test_a_name_with_other_than_ascii_is_refused_on_mysql(self):
        dag = _sdk_dag(_python_dag("producer", outlets=[Asset("orders")]))
        _outlet(dag)["name"] = "bestellungen-ü"

        with conf_vars({("database", "sql_alchemy_conn"): "mysql+mysqldb://u:p@localhost/airflow"}):
            proc = _parse(dag)
        assert proc.parsing_result.import_errors == {
            "dag.native": "ValueError: Invalid asset at /tasks/0/__var/outlets/0/__var: "
            "Asset name must only consist of ASCII characters"
        }

        proc = _parse(dag)
        assert proc.parsing_result.import_errors is None


FILE_DELETE = "airflow.providers.standard.triggers.file.FileDeleteTrigger"
MESSAGE_QUEUE = "airflow.providers.common.messaging.triggers.msg_queue.MessageQueueTrigger"
SQS_QUEUE = "https://sqs.us-east-1.amazonaws.com/1/q"


def _watching(trigger: Any, *, name: str = "incoming") -> Asset:
    return Asset("orders", "gs://b/orders", watchers=[AssetWatcher(name=name, trigger=trigger)])


def _schedule_watchers(dag: LazyDeserializedDAG) -> list[dict[str, Any]]:
    return dag.data["dag"]["timetable"]["__var"]["asset_condition"]["objects"][0]["watchers"]


def _stored_watchers(proc: LangSDKDagFileProcessorProcess, dag_id: str) -> list[dict[str, Any]]:
    return _stored(proc, dag_id)["timetable"]["__var"]["asset_condition"]["objects"][0]["watchers"]


class TestBuildWatcherTriggers:
    def test_a_watcher_is_stored_as_a_python_dag_stores_it(self):
        python_dag = _python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv", 2))])
        expected = DagSerialization.to_dict(python_dag)["dag"]["timetable"]["__var"]["asset_condition"]
        dag = _sdk_dag(python_dag)
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
        }

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        stored = _stored(proc, "watched")["timetable"]["__var"]["asset_condition"]
        assert stored == expected
        assert stored["objects"][0]["watchers"] == [
            {
                "name": "incoming",
                "trigger": {
                    "classpath": FILE_DELETE,
                    "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
                },
            }
        ]

    def test_a_wrapper_is_stored_as_the_trigger_it_wraps_with_its_queue(self):
        from airflow.providers.common.messaging.triggers.msg_queue import MessageQueueTrigger

        wrapper = MessageQueueTrigger(
            scheme="sqs", sqs_queue=SQS_QUEUE, aws_conn_id="aws_default", queue="fast"
        )
        python_dag = _python_dag("watched", schedule=[_watching(wrapper)])
        expected = DagSerialization.to_dict(python_dag)["dag"]["timetable"]["__var"]["asset_condition"]
        dag = _sdk_dag(python_dag)
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": MESSAGE_QUEUE,
            "kwargs": {"scheme": "sqs", "sqs_queue": SQS_QUEUE, "aws_conn_id": "aws_default"},
            "queue": "fast",
        }

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        [watcher] = _stored_watchers(proc, "watched")
        assert watcher["trigger"]["classpath"] == "airflow.providers.amazon.aws.triggers.sqs.SqsSensorTrigger"
        assert watcher["trigger"]["queue"] == "fast"
        assert _stored(proc, "watched")["timetable"]["__var"]["asset_condition"] == expected

    def test_the_arguments_of_a_reference_are_constructed_with_the_python_values(self):
        dag = _sdk_dag(_python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": {"__type": "timedelta", "__var": 3}},
        }

        with patch.object(FileDeleteTrigger, "__init__", autospec=True, return_value=None) as init:
            with patch.object(FileDeleteTrigger, "serialize", autospec=True, return_value=(FILE_DELETE, {})):
                _parse(dag)

        assert init.call_args.kwargs == {
            "filepath": "/tmp/in.csv",
            "poke_interval": datetime.timedelta(seconds=3),
        }

    def test_every_asset_a_watcher_sits_in_is_built(self):
        scheduled = _watching(FileDeleteTrigger("/tmp/in.csv"), name="in")
        produced = Asset(
            "made",
            "gs://b/made",
            watchers=[AssetWatcher(name="made", trigger=FileDeleteTrigger("/tmp/out.csv"))],
        )
        dag = _sdk_dag(_python_dag("watched", schedule=[scheduled], outlets=[produced]))
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv"},
            "queue": "a",
        }
        dag.data["dag"]["tasks"][0]["__var"]["outlets"][0]["__var"]["watchers"][0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/out.csv"},
            "queue": "b",
        }

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        [call] = InProcessSidecar.instances[0].calls
        assert sorted(r.location for r in call.requests if r.type == "BuildWatcherTrigger") == [
            "/tasks/0/__var/outlets/0/__var/watchers/0/trigger",
            "/timetable/__var/asset_condition/objects/0/watchers/0/trigger",
        ]
        assert _stored_watchers(proc, "watched")[0]["trigger"]["queue"] == "a"
        outlet = _stored(proc, "watched")["tasks"][0]["__var"]["outlets"][0]["__var"]
        assert outlet["watchers"][0]["trigger"]["queue"] == "b"

    def test_the_same_trigger_in_many_places_and_dags_is_one_request(self):
        dags = []
        for dag_id in ("north", "south"):
            dag = _sdk_dag(
                _python_dag(
                    dag_id,
                    schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))],
                    outlets=[_watching(FileDeleteTrigger("/tmp/in.csv"))],
                )
            )
            dags.append(dag)

        proc = _parse(*dags)

        [call] = InProcessSidecar.instances[0].calls
        assert [r.type for r in call.requests].count("BuildWatcherTrigger") == 1
        assert proc.parsing_result.import_errors is None
        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["north", "south"]

    def test_an_asset_without_watchers_asks_for_no_trigger(self):
        proc = _parse(_sdk_dag(_python_dag("plain", schedule=[Asset("orders", "gs://b/orders")])))

        [call] = InProcessSidecar.instances[0].calls
        assert [r.type for r in call.requests] == ["NormalizeAssetUri"]
        assert proc.parsing_result.import_errors is None

    def test_a_class_that_is_not_an_event_trigger_is_an_import_error_for_its_dag_only(self):
        bad = _sdk_dag(_python_dag("bad", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        _schedule_watchers(bad)[0]["trigger"] = {
            "classpath": "airflow.providers.standard.triggers.file.FileTrigger",
            "kwargs": {"filepath": "/tmp/in.csv"},
        }
        good = _sdk_dag(_python_dag("good", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))

        with patch.object(FileTrigger, "__init__", autospec=True) as init:
            proc = _parse(bad, good)

        init.assert_not_called()
        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": "SidecarRequestFailed: Invalid asset watcher at "
            "/timetable/__var/asset_condition/objects/0/watchers/0/trigger: "
            "TypeError: airflow.providers.standard.triggers.file.FileTrigger is not a BaseEventTrigger, "
            "which an asset watcher needs"
        }

    @pytest.mark.parametrize(
        ("trigger", "error"),
        [
            pytest.param(
                {"classpath": "no_such_package.Trigger", "kwargs": {}},
                "ModuleNotFoundError: No module named 'no_such_package'",
                id="unknown module",
            ),
            pytest.param(
                {"classpath": FILE_DELETE, "kwargs": {"filepath": {"a": 1}}},
                "ValueError: filepath: a map must be wrapped as",
                id="an unwrapped map",
            ),
            pytest.param(
                {
                    "classpath": FILE_DELETE,
                    "kwargs": {"filepath": "/tmp/in.csv", "bogus": {"__type": "set", "__var": []}},
                },
                "ValueError: bogus: the value type 'set' is not supported",
                id="an unsupported value",
            ),
            pytest.param(
                {"classpath": FILE_DELETE, "kwargs": {"filepath": "/tmp/in.csv"}, "queue": "a"},
                None,
                id="valid",
            ),
        ],
    )
    def test_a_trigger_that_cannot_be_built_is_an_import_error_with_the_reason(self, trigger, error):
        dag = _sdk_dag(_python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        _schedule_watchers(dag)[0]["trigger"] = trigger

        proc = _parse(dag)

        if error is None:
            assert proc.parsing_result.import_errors is None
            return
        [message] = proc.parsing_result.import_errors.values()
        assert message.startswith("SidecarRequestFailed: Invalid asset watcher at ")
        assert error in message

    @pytest.mark.parametrize(
        ("watchers", "message"),
        [
            pytest.param(
                "not a list",
                "Invalid asset at /timetable/__var/asset_condition/objects/0: watchers must be a list",
                id="not a list",
            ),
            pytest.param(["nope"], "a watcher needs a name", id="not a map"),
            pytest.param([{"trigger": {"classpath": FILE_DELETE}}], "a watcher needs a name", id="no name"),
            pytest.param(
                [{"name": "", "trigger": {"classpath": FILE_DELETE}}],
                "a watcher needs a name",
                id="empty name",
            ),
            pytest.param([{"name": "w"}], "a watcher needs a trigger", id="no trigger"),
            pytest.param(
                [{"name": "w", "trigger": "x.Y"}], "a watcher needs a trigger", id="trigger not a map"
            ),
            pytest.param(
                [{"name": "w", "trigger": {"kwargs": {}}}],
                "a trigger needs the classpath of its class",
                id="no classpath",
            ),
            pytest.param(
                [{"name": "w", "trigger": {"classpath": 5}}],
                "a trigger needs the classpath of its class",
                id="classpath not a string",
            ),
            pytest.param(
                [{"name": "w", "trigger": {"classpath": FILE_DELETE, "kwargs": []}}],
                "the kwargs of a trigger must be a map",
                id="kwargs not a map",
            ),
            pytest.param(
                [{"name": "w", "trigger": {"classpath": FILE_DELETE, "queue": 5}}],
                "the queue of a trigger must be a string",
                id="queue not a string",
            ),
        ],
    )
    def test_a_watcher_that_is_not_the_shape_an_sdk_writes_is_an_import_error(self, watchers, message):
        dag = _sdk_dag(_python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        dag.data["dag"]["timetable"]["__var"]["asset_condition"]["objects"][0]["watchers"] = watchers

        proc = _parse(dag)

        [error] = proc.parsing_result.import_errors.values()
        assert error.startswith("ValueError: ")
        assert message in error
        assert proc.parsing_result.serialized_dags == []

    def test_a_trigger_without_kwargs_is_built_without_arguments(self):
        dag = _sdk_dag(_python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        _schedule_watchers(dag)[0]["trigger"] = {"classpath": FILE_DELETE}

        proc = _parse(dag)

        [error] = proc.parsing_result.import_errors.values()
        assert "TypeError" in error
        assert "filepath" in error

    def test_the_watchers_of_the_sdk_are_listed_with_where_they_sit(self):
        dag = _sdk_dag(_python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))

        [found] = list(iter_watcher_triggers(dag.data["dag"]))

        assert found.location == "/timetable/__var/asset_condition/objects/0/watchers/0/trigger"
        assert (found.classpath, found.queue) == (FILE_DELETE, None)
        assert found.kwargs == {"filepath": "/tmp/in.csv", "poke_interval": 5.0}
        assert found.watcher is _schedule_watchers(dag)[0]

    @pytest.mark.db_test
    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_the_trigger_rows_are_the_ones_a_python_dag_gets(self, session):
        from airflow.dag_processing.collection import DagModelOperation
        from airflow.models.asset import AssetModel

        python_dag = _python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv", 2))])
        dag = _sdk_dag(python_dag)
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
            "queue": "fast",
        }
        proc = _parse(dag)
        dags = {d.dag_id: d for d in proc.parsing_result.serialized_dags}

        orm_dags = DagModelOperation(dags, "testing", None).add_dags(session=session)
        orm_dags["watched"].is_paused = False
        orm_dags["watched"].is_stale = False
        asset_op = AssetModelOperation.collect(dags)
        orm_assets = asset_op.sync_assets(session=session)
        session.flush()
        asset_op.add_dag_asset_references(orm_dags, orm_assets, session=session)
        asset_op.activate_assets_if_possible(orm_assets.values(), session=session)
        asset_op.add_asset_trigger_references(orm_assets, session=session)
        session.flush()

        [trigger] = session.scalars(select(AssetModel)).one().triggers
        assert (trigger.classpath, trigger.kwargs) == (
            FILE_DELETE,
            {"filepath": "/tmp/in.csv", "poke_interval": 2},
        )


PARTITION_MAPPERS = "airflow.partition_mappers."
PREFIX_STRIP = "airflow.example_dags.plugins.custom_partition_mapper.PrefixStripMapper"


def _plugin(path: str, **kwargs: Any) -> dict[str, Any]:
    return {"__type": path, "__kwargs": kwargs}


def _core(name: str, **kwargs: Any) -> dict[str, Any]:
    return _plugin(f"{PARTITION_MAPPERS}{name}", **kwargs)


def _partitioned(
    dag_id: str, *, default: Any = None, pairs: Sequence[tuple[str, Any]] = ()
) -> LazyDeserializedDAG:
    """Return a Dag with the partitioned asset schedule in the form an SDK writes it."""
    dag = _sdk_dag(_python_dag(dag_id))
    kwargs: dict[str, Any] = {"assets": {"__type": "asset", "name": "orders", "uri": "orders"}}
    if default is not None:
        kwargs["default_mapper"] = default
    if pairs:
        kwargs["mappers"] = [[{"__type": "asset", "name": name, "uri": name}, m] for name, m in pairs]
    dag.data["dag"]["timetable"] = {"__type": PARTITIONED_ASSET_TIMETABLE, "__kwargs": kwargs}
    return dag


def _build_mappers(*dags: LazyDeserializedDAG) -> tuple[PostParseContext, list[Any]]:
    """Run the step on *dags* as the Dag processor does, and return the context and the requests it sent."""
    step = BuildPartitionMappers()
    requests = collect_requests(list(dags), [step])
    ctx = PostParseContext(bundle_name=BUNDLE_NAME, dag_file_rel_path="dag.native")
    if requests.requests:
        reply = resolve(ResolveParseRequests(requests=requests.requests), SidecarContext())
        replies = ParseReplies.model_validate_json(reply.model_dump_json())
        ctx.sidecar_results = read_replies(requests, replies)
    for dag in dags:
        step.apply(dag.data, ctx)
    return ctx, requests.requests


def _stored_form(ctx: PostParseContext, dag_id: str, location: str) -> dict[str, Any]:
    return encode_partition_mapper(ctx.results[(dag_id, location)])


@pytest.fixture
def plugin_mapper():
    with patch(
        "airflow.plugins_manager.get_partition_mapper_plugins",
        autospec=True,
        return_value={PREFIX_STRIP: PrefixStripMapper},
    ):
        yield


class TestBuildPartitionMappers:
    def test_the_mappers_of_a_schedule_are_built_where_the_timetable_step_reads_them(self):
        rollup = _core(
            "base.RollupMapper",
            upstream_mapper=_core("temporal.StartOfDayMapper", timezone="Europe/Amsterdam"),
            window=_core("window.DayWindow", direction="backward"),
            wait_policy=_core("wait_policy.MinimumCount", n=-2),
        )
        chain = _core(
            "chain.ChainMapper",
            mappers=[
                _core("temporal.StartOfDayMapper"),
                _core("fixed_key.FixedKeyMapper", downstream_key="x"),
            ],
        )
        dag = _partitioned(
            "consumer", default=_core("identity.IdentityMapper"), pairs=[("a", rollup), ("b", chain)]
        )
        sent = copy.deepcopy(dag.data)

        ctx, requests = _build_mappers(dag)

        assert requests == []
        assert dag.data == sent
        assert set(ctx.results) == {
            ("consumer", "/timetable/__kwargs/default_mapper"),
            ("consumer", "/timetable/__kwargs/mappers/0/1"),
            ("consumer", "/timetable/__kwargs/mappers/1/1"),
        }
        assert _stored_form(ctx, "consumer", "/timetable/__kwargs/mappers/0/1") == encode_partition_mapper(
            RollupMapper(
                upstream_mapper=StartOfDayMapper(timezone="Europe/Amsterdam"),
                window=DayWindow(direction="backward"),
                wait_policy=MinimumCount(-2),
            )
        )
        assert _stored_form(ctx, "consumer", "/timetable/__kwargs/mappers/1/1") == encode_partition_mapper(
            ChainMapper(StartOfDayMapper(), FixedKeyMapper("x"))
        )

    @pytest.mark.usefixtures("plugin_mapper")
    def test_a_plugin_mapper_is_built_by_the_sidecar_and_decoded_here(self):
        dag = _partitioned("consumer", default=_plugin(PREFIX_STRIP, prefix="eu", separator="/"))

        ctx, requests = _build_mappers(dag)

        assert requests == [
            BuildPartitionMapperRef(
                import_path=PREFIX_STRIP,
                kwargs={"prefix": "eu", "separator": "/"},
                location="/timetable/__kwargs/default_mapper",
            )
        ]
        built = ctx.results[("consumer", "/timetable/__kwargs/default_mapper")]
        assert type(built) is PrefixStripMapper
        assert (built.prefix, built.separator) == ("eu", "/")
        assert encode_partition_mapper(built) == encode_partition_mapper(
            PrefixStripMapper("eu", separator="/")
        )

    @pytest.mark.usefixtures("plugin_mapper")
    def test_a_plugin_mapper_nested_in_a_built_in_one_is_built_into_it(self):
        chain = _core(
            "chain.ChainMapper",
            mappers=[
                _plugin(PREFIX_STRIP, prefix="eu"),
                _core("fixed_key.FixedKeyMapper", downstream_key="all"),
            ],
        )
        rollup = _core(
            "base.RollupMapper",
            upstream_mapper=_plugin(PREFIX_STRIP, prefix="us", max_downstream_keys=3),
            window=_core("window.SegmentWindow", segments=["a", "b"]),
        )
        dag = _partitioned("consumer", pairs=[("a", chain), ("b", rollup)])

        ctx, requests = _build_mappers(dag)

        assert [request.location for request in requests] == [
            "/timetable/__kwargs/mappers/0/1/__kwargs/mappers/0",
            "/timetable/__kwargs/mappers/1/1/__kwargs/upstream_mapper",
        ]
        assert _stored_form(ctx, "consumer", "/timetable/__kwargs/mappers/0/1") == encode_partition_mapper(
            ChainMapper(PrefixStripMapper("eu"), FixedKeyMapper("all"))
        )
        assert _stored_form(ctx, "consumer", "/timetable/__kwargs/mappers/1/1") == encode_partition_mapper(
            RollupMapper(
                upstream_mapper=PrefixStripMapper("us", max_downstream_keys=3),
                window=SegmentWindow(["a", "b"]),
            )
        )

    @pytest.mark.usefixtures("plugin_mapper")
    def test_the_same_plugin_mapper_in_many_places_and_dags_is_one_request(self):
        same = _plugin(PREFIX_STRIP, prefix="eu")
        north = _partitioned("north", default=same, pairs=[("a", same), ("b", same)])
        south = _partitioned("south", default=same)

        ctx, requests = _build_mappers(north, south)

        assert len(requests) == 1
        assert len(ctx.results) == 4

    def test_a_schedule_of_built_ins_asks_the_sidecar_for_nothing(self):
        dag = _partitioned("consumer", default=_core("identity.IdentityMapper"))

        assert collect_requests([dag], [BuildPartitionMappers()]).requests == []

    @pytest.mark.parametrize(
        "timetable",
        [
            pytest.param(None, id="no schedule"),
            pytest.param("@daily", id="a string"),
            pytest.param(
                {"__type": "airflow.timetables.simple.OnceTimetable", "__var": {}}, id="stored once"
            ),
        ],
    )
    def test_a_schedule_that_has_no_sdk_form_of_mappers_is_left_alone(self, timetable):
        dag = _sdk_dag(_python_dag("plain"))
        dag.data["dag"]["timetable"] = timetable

        ctx, requests = _build_mappers(dag)

        assert (ctx.results, requests) == ({}, [])

    def test_a_python_partitioned_schedule_in_the_stored_form_is_left_alone(self):
        asset = Asset("orders")
        dag = _sdk_dag(
            _python_dag(
                "consumer",
                schedule=PartitionedAssetTimetable(
                    assets=asset, partition_mapper_config={asset: StartOfDayMapper()}
                ),
            )
        )

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert InProcessSidecar.instances[0].calls[0].requests[0].type == "NormalizeAssetUri"
        assert not any(
            isinstance(r, BuildPartitionMapperRef) for r in InProcessSidecar.instances[0].calls[0].requests
        )

    def test_a_mapper_that_cannot_be_built_is_an_import_error_for_its_dag_only(self):
        bad = _partitioned("bad", pairs=[("a", _core("identity.IdentityMapper", other=1))])
        good = _sdk_dag(_python_dag("good"))

        proc = _parse(bad, good)

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": (
                "ValueError: Invalid partition mapper at /timetable/__kwargs/mappers/0/1: "
                "unexpected argument 'other'"
            )
        }

    def test_a_schedule_with_mappers_that_are_not_pairs_is_an_import_error_for_its_dag_only(self):
        bad = _partitioned("bad")
        bad.data["dag"]["timetable"]["__kwargs"]["mappers"] = {"a": 1}
        good = _sdk_dag(_python_dag("good"))

        proc = _parse(bad, good)

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert (
            "Invalid partition mapper config at /timetable/__kwargs/mappers: expected a list"
            in (proc.parsing_result.import_errors["dag.native"])
        )

    @pytest.mark.parametrize(
        "path",
        [
            pytest.param("my_plugin.mappers.Fiscal", id="not registered"),
            pytest.param("os.path.join", id="not a class of a plugin"),
        ],
    )
    def test_a_plugin_mapper_that_no_plugin_registers_is_an_import_error_for_its_dag_only(self, path):
        bad = _partitioned("bad", pairs=[("a", _plugin(path, prefix="eu"))])
        good = _sdk_dag(_python_dag("good"))

        proc = _parse(bad, good)

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": (
                "SidecarRequestFailed: Invalid partition mapper at /timetable/__kwargs/mappers/0/1: "
                f"PartitionMapperNotFound: PartitionMapper class '{path}' could not be imported or "
                "you have a top level database access that disrupted the session. "
                "Please check the airflow best practices documentation."
            )
        }

    @pytest.mark.usefixtures("plugin_mapper")
    def test_a_plugin_mapper_that_the_sidecar_cannot_construct_is_an_import_error_with_the_reason(self):
        bad = _partitioned("bad", default=_plugin(PREFIX_STRIP, prefix=""))

        proc = _parse(bad)

        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": (
                "SidecarRequestFailed: Invalid partition mapper at /timetable/__kwargs/default_mapper: "
                "ValueError: prefix must be a non-empty string."
            )
        }

    @pytest.mark.usefixtures("plugin_mapper")
    def test_a_plugin_mapper_that_cannot_be_decoded_is_an_import_error_with_the_reason(self):
        bad = _partitioned("bad", default=_plugin(PREFIX_STRIP, prefix="eu"))

        with patch.object(
            post_parse_steps, "decode_partition_mapper", autospec=True, side_effect=KeyError("prefix")
        ):
            proc = _parse(bad)

        assert proc.parsing_result.import_errors == {
            "dag.native": "ValueError: Invalid partition mapper at /timetable/__kwargs/default_mapper: KeyError('prefix')"
        }

    def test_an_answer_that_is_not_a_partition_mapper_is_refused(self):
        dag = _partitioned("consumer", default=_plugin(PREFIX_STRIP, prefix="eu"))
        ctx = PostParseContext(bundle_name=BUNDLE_NAME, dag_file_rel_path="dag.native")
        ctx.sidecar_results = {
            ("consumer", "/timetable/__kwargs/default_mapper"): NormalizedAssetUri(uri="x")
        }

        with pytest.raises(TypeError, match="Invalid partition mapper at /timetable/__kwargs/default_mapper"):
            BuildPartitionMappers().apply(dag.data, ctx)


TIMETABLES = "airflow.timetables."
PLUGIN_TIMETABLE = (
    "airflow.example_dags.plugins.custom_partition_timetable.ScheduledRuntimePartitionTimetable"
)
FILE_DELETE_TRIGGER = {"classpath": FILE_DELETE, "kwargs": {"filepath": "/tmp/in.csv"}}


def _raw_asset(name: str, uri: str, **kwargs: Any) -> dict[str, Any]:
    """Return an asset as an SDK writes it, with the URI as its author wrote it."""
    return {**encode_asset_like(Asset(name, uri, **kwargs)), "uri": uri}


def _timetable_envelope(path: str, **kwargs: Any) -> dict[str, Any]:
    return {"__type": f"{TIMETABLES}{path}", "__kwargs": kwargs}


def _scheduled(dag_id: str, timetable: Any, **dag_fields: Any) -> LazyDeserializedDAG:
    """Return a Dag whose ``timetable`` is *timetable*, as an SDK writes the schedule."""
    dag = _sdk_dag(_python_dag(dag_id))
    dag.data["dag"]["timetable"] = timetable
    dag.data["dag"].update(dag_fields)
    return dag


def _python_stored(dag_id: str, schedule: Any) -> dict[str, Any]:
    """Return what a Python Dag with *schedule* stores of itself."""
    return DagSerialization.to_dict(_python_dag(dag_id, schedule=schedule))["dag"]


def _by_content(dependencies: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(dependencies, key=lambda dependency: json.dumps(dependency, sort_keys=True))


ORDERS, STOCK = _raw_asset("orders", "GS://b/orders/"), _raw_asset("stock", "GS://b/stock/")
PYTHON_ORDERS, PYTHON_STOCK = Asset("orders", "GS://b/orders/"), Asset("stock", "GS://b/stock/")
BOTH = {"__type": "asset_all", "objects": [ORDERS, STOCK]}
CRON_ENVELOPE = _timetable_envelope("trigger.CronTriggerTimetable", expression="0 5 * * *", timezone="UTC")
CRON = CronTriggerTimetable("0 5 * * *", timezone="UTC")

SCHEDULES = [
    pytest.param(
        _timetable_envelope("simple.AssetTriggeredTimetable", assets=ORDERS),
        AssetTriggeredTimetable(PYTHON_ORDERS),
        id="asset",
    ),
    pytest.param(
        _timetable_envelope(
            "simple.AssetTriggeredTimetable", assets={"__type": "asset_any", "objects": [ORDERS, STOCK]}
        ),
        AssetTriggeredTimetable(PYTHON_ORDERS | PYTHON_STOCK),
        id="any",
    ),
    pytest.param(
        _timetable_envelope("simple.AssetTriggeredTimetable", assets=BOTH),
        AssetTriggeredTimetable(PYTHON_ORDERS & PYTHON_STOCK),
        id="all",
    ),
    pytest.param(
        _timetable_envelope("assets.AssetOrTimeSchedule", assets=BOTH, timetable=CRON_ENVELOPE),
        AssetOrTimeSchedule(assets=PYTHON_ORDERS & PYTHON_STOCK, timetable=CRON),
        id="asset or time",
    ),
    pytest.param(
        _timetable_envelope("assets.AssetAndTimeSchedule", assets=BOTH, timetable=CRON_ENVELOPE),
        AssetAndTimeSchedule(assets=PYTHON_ORDERS & PYTHON_STOCK, timetable=CRON),
        id="asset and time",
    ),
    pytest.param(
        _timetable_envelope(
            "simple.PartitionedAssetTimetable",
            assets=BOTH,
            default_mapper=_core("temporal.StartOfHourMapper"),
            mappers=[[STOCK, _core("temporal.StartOfDayMapper", timezone="Europe/Amsterdam")]],
        ),
        PartitionedAssetTimetable(
            assets=PYTHON_ORDERS & PYTHON_STOCK,
            partition_mapper_config={PYTHON_STOCK: StartOfDayMapper(timezone="Europe/Amsterdam")},
            default_partition_mapper=StartOfHourMapper(),
        ),
        id="partitioned",
    ),
    pytest.param(
        _timetable_envelope(
            "simple.PartitionedAssetTimetable",
            assets=ORDERS,
            default_mapper=_core(
                "base.RollupMapper",
                upstream_mapper=_core("temporal.StartOfDayMapper"),
                window=_core("window.DayWindow"),
            ),
        ),
        PartitionedAssetTimetable(
            assets=PYTHON_ORDERS,
            default_partition_mapper=RollupMapper(upstream_mapper=StartOfDayMapper(), window=DayWindow()),
        ),
        id="partitioned with a rollup",
    ),
    pytest.param(
        _timetable_envelope("simple.PartitionedAssetTimetable", assets=ORDERS),
        PartitionedAssetTimetable(assets=PYTHON_ORDERS),
        id="partitioned without mappers",
    ),
]


class TestBuildTimetables:
    @pytest.mark.parametrize("data_intervals", ["False", "True"])
    @pytest.mark.parametrize("schedule", [None, "@once", "@daily", "0 5 * * 1-5", "@weekly"])
    def test_a_schedule_string_is_stored_as_a_python_dag_stores_it(self, schedule, data_intervals):
        with conf_vars({("scheduler", "create_cron_data_intervals"): data_intervals}):
            expected = _python_stored("scheduled", schedule)["timetable"]

            proc = _parse(_scheduled("scheduled", schedule))

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "scheduled")["timetable"] == expected

    def test_a_continuous_schedule_is_stored_as_a_python_dag_stores_it(self):
        dag = _scheduled("scheduled", "@continuous", max_active_runs=1)

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "scheduled")["timetable"] == encode_timetable(ContinuousTimetable())

    @pytest.mark.parametrize(
        ("timezone", "stored_timezone"),
        [("Europe/Amsterdam", "Europe/Amsterdam"), ("UTC", "UTC"), (3600, 3600), (0, "UTC")],
    )
    def test_the_timezone_of_the_dag_is_the_one_of_its_cron_expression(self, timezone, stored_timezone):
        with conf_vars({("scheduler", "create_cron_data_intervals"): "False"}):
            proc = _parse(_scheduled("scheduled", "@daily", timezone=timezone))

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "scheduled")["timetable"]["__var"]["timezone"] == stored_timezone

    def test_a_dag_without_a_timezone_takes_the_one_of_the_config(self):
        dag = _scheduled("scheduled", "@daily")
        del dag.data["dag"]["timezone"]

        with conf_vars({("core", "default_timezone"): "Europe/Amsterdam"}):
            from airflow import settings

            with patch.object(settings, "TIMEZONE", pendulum.timezone("Europe/Amsterdam")):
                proc = _parse(dag)

        assert _stored(proc, "scheduled")["timetable"]["__var"]["timezone"] == "Europe/Amsterdam"

    @pytest.mark.parametrize("timezone", ["Not/AZone", True, 1.5, []])
    def test_a_timezone_that_is_not_one_is_an_import_error_for_its_dag_only(self, timezone):
        bad = _scheduled("bad", "@daily", timezone=timezone)

        proc = _parse(bad, _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": f"ValueError: Invalid timezone of the Dag: {timezone!r}"
        }

    @pytest.mark.parametrize(("sent", "expected"), SCHEDULES)
    def test_a_timetable_with_assets_is_stored_as_a_python_dag_stores_it(self, sent, expected):
        python = _python_stored("scheduled", expected)

        proc = _parse(_scheduled("scheduled", sent))

        assert proc.parsing_result.import_errors is None
        stored = _stored(proc, "scheduled")
        assert stored["timetable"] == python["timetable"]
        assert _by_content(stored["dag_dependencies"]) == _by_content(python["dag_dependencies"])

    @pytest.mark.parametrize(
        ("sent", "expected"),
        [
            pytest.param(
                _timetable_envelope("trigger.CronTriggerTimetable", expression="@daily", timezone="UTC"),
                CronTriggerTimetable("@daily", timezone="UTC"),
                id="cron trigger",
            ),
            pytest.param(
                _timetable_envelope(
                    "interval.CronDataIntervalTimetable", expression="@daily", timezone="UTC"
                ),
                CronDataIntervalTimetable("@daily", timezone="UTC"),
                id="cron data interval",
            ),
            pytest.param(
                _timetable_envelope("trigger.DeltaTriggerTimetable", delta=3600, interval=60),
                DeltaTriggerTimetable(datetime.timedelta(hours=1), interval=datetime.timedelta(minutes=1)),
                id="delta trigger",
            ),
            pytest.param(
                _timetable_envelope(
                    "trigger.MultipleCronTriggerTimetable", crons=["@daily", "@hourly"], timezone="UTC"
                ),
                MultipleCronTriggerTimetable("@daily", "@hourly", timezone="UTC"),
                id="multiple crons",
            ),
            pytest.param(
                _timetable_envelope(
                    "events.EventsTimetable",
                    event_dates=["2026-03-02T00:00:00Z", "2026-03-01T00:00:00+01:00"],
                ),
                EventsTimetable(
                    [
                        pendulum.datetime(2026, 3, 2, tz="UTC"),
                        pendulum.datetime(2026, 3, 1, tz="Europe/Paris"),
                    ]
                ),
                id="events",
            ),
            pytest.param(_timetable_envelope("simple.OnceTimetable"), OnceTimetable(), id="once"),
        ],
    )
    def test_a_built_in_timetable_is_stored_as_a_python_dag_stores_it(self, sent, expected):
        python = _python_stored("scheduled", expected)["timetable"]

        proc = _parse(_scheduled("scheduled", sent))

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "scheduled")["timetable"] == python
        assert InProcessSidecar.instances == []

    def test_a_timetable_in_the_stored_form_is_left_as_it_is(self):
        stored = _python_stored("scheduled", CRON)["timetable"]
        legacy = {"__type": f"{TIMETABLES}simple.OnceTimetable", "__var": {}}

        proc = _parse(_scheduled("python", stored), _scheduled("legacy", legacy))

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "python")["timetable"] == stored
        assert _stored(proc, "legacy")["timetable"] == legacy

    def test_a_dag_that_has_no_timetable_is_still_refused(self):
        dag = _scheduled("scheduled", None)
        del dag.data["dag"]["timetable"]

        proc = _parse(dag)

        assert proc.parsing_result.serialized_dags == []
        assert "scheduled" in proc.parsing_result.import_errors["dag.native"]

    def test_the_assets_of_the_schedule_are_normalized_where_the_sdk_writes_them(self):
        sent = _timetable_envelope(
            "simple.PartitionedAssetTimetable",
            assets=BOTH,
            mappers=[[STOCK, _core("temporal.StartOfDayMapper")]],
        )
        dag = _scheduled("scheduled", sent)
        requests = collect_requests([dag], [post_parse_steps.NormalizeAssets()])

        assert [location for _, location in requests.indices] == [
            "/timetable/__kwargs/assets/objects/0/uri",
            "/timetable/__kwargs/assets/objects/1/uri",
            "/timetable/__kwargs/mappers/0/0/uri",
        ]
        proc = _parse(dag)
        assert [
            o["uri"] for o in _stored(proc, "scheduled")["timetable"]["__var"]["asset_condition"]["objects"]
        ] == [
            "gs://b/orders",
            "gs://b/stock",
        ]
        assert _stored(proc, "scheduled")["timetable"]["__var"]["partition_mapper_config"][0][0]["uri"] == (
            "gs://b/stock"
        )

    def test_a_watcher_of_the_schedule_is_built_by_the_sidecar_and_kept(self):
        watched = _raw_asset("incoming", "gs://b/incoming")
        watched["watchers"] = [{"name": "w", "trigger": FILE_DELETE_TRIGGER}]
        python = Asset(
            "incoming",
            "gs://b/incoming",
            watchers=[AssetWatcher(name="w", trigger=FileDeleteTrigger(filepath="/tmp/in.csv"))],
        )

        proc = _parse(
            _scheduled("watched", _timetable_envelope("simple.AssetTriggeredTimetable", assets=watched))
        )

        assert proc.parsing_result.import_errors is None
        assert (
            _stored(proc, "watched")["timetable"]
            == _python_stored("w", AssetTriggeredTimetable(python))["timetable"]
        )
        assert [type(request).__name__ for request in InProcessSidecar.instances[0].calls[0].requests] == [
            "NormalizeAssetUri",
            "BuildWatcherTrigger",
        ]

    @pytest.mark.parametrize("config", ["False", "True"])
    def test_batching_defaults_for_an_sdk_that_leaves_it_out_as_it_does_for_a_python_dag(self, config):
        both = _timetable_envelope("simple.AssetTriggeredTimetable", assets=BOTH)
        one = _timetable_envelope("simple.AssetTriggeredTimetable", assets=ORDERS)

        with conf_vars({("scheduler", "batch_asset_events"): config}):
            proc = _parse(_scheduled("both", both), _scheduled("one", one))

        assert _stored(proc, "both")["timetable"]["__var"]["batch_asset_events"] is True
        assert _stored(proc, "one")["timetable"]["__var"]["batch_asset_events"] is (config == "True")

    @pytest.mark.parametrize(
        ("sent", "message"),
        [
            pytest.param(
                _timetable_envelope("simple.AssetTriggeredTimetable", assets=BOTH, batch_asset_events=False),
                "Asset AND conditions require batch_asset_events=True",
                id="all without batching",
            ),
            pytest.param(
                _timetable_envelope(
                    "simple.PartitionedAssetTimetable",
                    assets=ORDERS,
                    batch_asset_events=False,
                    default_mapper=_core(
                        "base.RollupMapper",
                        upstream_mapper=_core("temporal.StartOfDayMapper"),
                        window=_core("window.DayWindow"),
                    ),
                ),
                "Partition rollups require batch_asset_events=True",
                id="rollup without batching",
            ),
        ],
    )
    def test_no_batching_where_python_needs_it_is_an_import_error_for_its_dag_only(self, sent, message):
        proc = _parse(_scheduled("bad", sent), _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert message in proc.parsing_result.import_errors["dag.native"]

    @pytest.mark.parametrize(
        ("sent", "message"),
        [
            pytest.param(
                _timetable_envelope(
                    "trigger.CronTriggerTimetable", expression="@daily", timezone="UTC", other=1
                ),
                "ValueError: Invalid timetable at /timetable: unexpected argument 'other'",
                id="unknown argument",
            ),
            pytest.param(
                _timetable_envelope("trigger.CronTriggerTimetable", expression="@daily"),
                "ValueError: Invalid timetable at /timetable: timezone is required",
                id="missing argument",
            ),
            pytest.param(
                _timetable_envelope(
                    "assets.AssetOrTimeSchedule",
                    assets=ORDERS,
                    timetable=_timetable_envelope("simple.NullTimetable"),
                ),
                "ValueError: Invalid timetable at /timetable/__kwargs/timetable: a timetable that never schedules",
                id="nothing to combine with assets",
            ),
            pytest.param(
                _timetable_envelope(
                    "assets.AssetOrTimeSchedule",
                    assets=ORDERS,
                    timetable=_timetable_envelope("simple.AssetTriggeredTimetable", assets=STOCK),
                ),
                "ValueError: Invalid timetable at /timetable/__kwargs/timetable: a timetable that takes assets",
                id="nested assets",
            ),
            pytest.param(
                _timetable_envelope(
                    "simple.AssetTriggeredTimetable", assets={"__type": "asset_alias", "name": "al"}
                ),
                "is not an asset condition: KeyError('group')",
                id="alias without group",
            ),
        ],
    )
    def test_a_timetable_that_cannot_be_built_is_an_import_error_for_its_dag_only(self, sent, message):
        proc = _parse(_scheduled("bad", sent), _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert message in proc.parsing_result.import_errors["dag.native"]

    @pytest.mark.parametrize("schedule", ["not a cron", "", "  ", "61 * * * *"])
    def test_a_cron_expression_that_is_not_one_is_an_import_error_for_its_dag_only(self, schedule):
        proc = _parse(_scheduled("bad", schedule), _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert "has an invalid timetable" in proc.parsing_result.import_errors["dag.native"]

    def test_a_delta_that_is_not_positive_is_an_import_error(self):
        sent = _timetable_envelope("interval.DeltaDataIntervalTimetable", delta=0)

        proc = _parse(_scheduled("bad", sent))

        assert "schedule interval must be positive" in proc.parsing_result.import_errors["dag.native"]

    def test_a_plugin_timetable_that_is_not_registered_is_an_import_error_for_its_dag_only(self):
        bad = _scheduled("bad", {"__type": "my_plugin.Fiscal", "__kwargs": {"cron": "@daily"}})

        proc = _parse(bad, _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": "SidecarRequestFailed: Invalid timetable at /timetable: "
            "TimetableNotRegistered: Timetable class 'my_plugin.Fiscal' is not registered or "
            "you have a top level database access that disrupted the session. "
            "Please check the airflow best practices documentation."
        }

    def test_a_plugin_path_is_refused_before_it_is_imported(self):
        bad = _scheduled("bad", {"__type": "os.path.join", "__kwargs": {}})

        with patch("airflow.sdk._shared.module_loading.import_string", autospec=True) as import_string:
            proc = _parse(bad)

        assert "TimetableNotRegistered" in proc.parsing_result.import_errors["dag.native"]
        import_string.assert_not_called()

    @pytest.mark.usefixtures("plugin_timetable")
    def test_a_plugin_timetable_is_built_by_the_sidecar_and_decoded_here(self):
        sent = {"__type": PLUGIN_TIMETABLE, "__kwargs": {"cron": "0 5 * * *", "timezone": "Europe/Amsterdam"}}

        proc = _parse(_scheduled("scheduled", sent))

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "scheduled")["timetable"] == encode_timetable(
            ScheduledRuntimePartitionTimetable("0 5 * * *", timezone="Europe/Amsterdam")
        )
        [call] = InProcessSidecar.instances[0].calls
        assert call.requests == [
            BuildTimetableRef(
                import_path=PLUGIN_TIMETABLE,
                kwargs={"cron": "0 5 * * *", "timezone": "Europe/Amsterdam"},
                location="/timetable",
            )
        ]

    @pytest.mark.usefixtures("plugin_timetable")
    @pytest.mark.parametrize(
        ("path", "sdk_class"),
        [
            ("assets.AssetOrTimeSchedule", AssetOrTimeSchedule),
            ("assets.AssetAndTimeSchedule", AssetAndTimeSchedule),
        ],
    )
    def test_a_plugin_timetable_combined_with_assets_is_built_into_it(self, path, sdk_class):
        inner = {"__type": PLUGIN_TIMETABLE, "__kwargs": {"cron": "0 5 * * *", "timezone": "UTC"}}
        sent = _timetable_envelope(path, assets=BOTH, timetable=inner)

        proc = _parse(_scheduled("scheduled", sent))

        assert proc.parsing_result.import_errors is None
        expected = sdk_class(
            assets=PYTHON_ORDERS & PYTHON_STOCK,
            timetable=ScheduledRuntimePartitionTimetable("0 5 * * *", timezone="UTC"),
        )
        assert _stored(proc, "scheduled")["timetable"] == encode_timetable(expected)
        requests = InProcessSidecar.instances[0].calls[0].requests
        assert [r.location for r in requests if isinstance(r, BuildTimetableRef)] == [
            "/timetable/__kwargs/timetable"
        ]

    @pytest.mark.usefixtures("plugin_timetable")
    def test_the_same_plugin_timetable_in_many_dags_is_one_request(self):
        sent = {"__type": PLUGIN_TIMETABLE, "__kwargs": {"cron": "0 5 * * *", "timezone": "UTC"}}

        proc = _parse(*(_scheduled(f"scheduled_{n}", copy.deepcopy(sent)) for n in range(3)))

        assert len(proc.parsing_result.serialized_dags) == 3
        [call] = InProcessSidecar.instances[0].calls
        assert len(call.requests) == 1

    @pytest.mark.usefixtures("plugin_timetable")
    def test_a_plugin_timetable_that_the_sidecar_cannot_construct_is_an_import_error_with_the_reason(self):
        sent = {"__type": PLUGIN_TIMETABLE, "__kwargs": {"cron": "0 5 * * *"}}

        proc = _parse(_scheduled("bad", sent))

        assert proc.parsing_result.serialized_dags == []
        message = proc.parsing_result.import_errors["dag.native"]
        assert message.startswith("SidecarRequestFailed: Invalid timetable at /timetable: TypeError: ")
        assert "timezone" in message

    @pytest.mark.usefixtures("plugin_timetable")
    def test_a_plugin_timetable_that_cannot_be_decoded_is_an_import_error_with_the_reason(self):
        sent = {"__type": PLUGIN_TIMETABLE, "__kwargs": {"cron": "0 5 * * *", "timezone": "UTC"}}

        with patch.object(post_parse_steps, "decode_timetable", autospec=True, side_effect=KeyError("cron")):
            proc = _parse(_scheduled("bad", sent))

        assert proc.parsing_result.import_errors == {
            "dag.native": "ValueError: Invalid timetable at /timetable: KeyError('cron')"
        }

    def test_an_answer_that_is_not_a_timetable_is_refused(self):
        dag = _scheduled("scheduled", {"__type": PLUGIN_TIMETABLE, "__kwargs": {}})
        ctx = PostParseContext(bundle_name=BUNDLE_NAME, dag_file_rel_path="dag.native")
        ctx.sidecar_results = {("scheduled", "/timetable"): NormalizedAssetUri(uri="x")}

        with pytest.raises(TypeError, match="Invalid timetable at /timetable: got NormalizedAssetUri"):
            post_parse_steps.BuildTimetables().apply(dag.data, ctx)

    def test_a_partition_mapper_that_no_step_built_is_an_error(self):
        dag = _scheduled(
            "scheduled",
            _timetable_envelope("simple.PartitionedAssetTimetable", assets=ORDERS, default_mapper={}),
        )
        ctx = PostParseContext(bundle_name=BUNDLE_NAME, dag_file_rel_path="dag.native")

        with pytest.raises(
            ValueError, match="no partition mapper was built at /timetable/__kwargs/default_mapper"
        ):
            post_parse_steps.BuildTimetables().apply(dag.data, ctx)

    @pytest.mark.usefixtures("plugin_mapper")
    def test_a_plugin_partition_mapper_is_built_into_the_timetable(self):
        sent = _timetable_envelope(
            "simple.PartitionedAssetTimetable",
            assets=ORDERS,
            default_mapper=_plugin(PREFIX_STRIP, prefix="eu", separator="/"),
            mappers=[[ORDERS, _plugin(PREFIX_STRIP, prefix="us")]],
        )

        proc = _parse(_scheduled("scheduled", sent))

        assert proc.parsing_result.import_errors is None
        expected = PartitionedAssetTimetable(
            assets=PYTHON_ORDERS,
            partition_mapper_config={PYTHON_ORDERS: PrefixStripMapper("us")},
            default_partition_mapper=PrefixStripMapper("eu", separator="/"),
        )
        assert _stored(proc, "scheduled")["timetable"] == _python_stored("scheduled", expected)["timetable"]


@pytest.fixture
def plugin_timetable():
    with patch(
        "airflow.plugins_manager.get_timetables_plugins",
        autospec=True,
        return_value={PLUGIN_TIMETABLE: ScheduledRuntimePartitionTimetable},
    ):
        yield


class TestDeclaredAssets:
    def test_each_asset_is_found_at_the_pointer_it_is_reported_with(self):
        a, b = Asset("a"), Asset("b")
        with DAG(
            "d",
            schedule=PartitionedAssetTimetable(
                assets=a & b,
                partition_mapper_config={b: StartOfDayMapper()},
                default_partition_mapper=StartOfDayMapper(),
            ),
        ) as python_dag:
            BaseOperator(task_id="first", inlets=[Asset("in"), Asset.ref(name="ref")], outlets=[Asset("out")])
            BashOperator.partial(task_id="second", outlets=[Asset("mapped"), AssetAlias("al")]).expand(
                bash_command=["a"]
            )
        dag = DagSerialization.to_dict(python_dag)["dag"]

        found = list(iter_declared_assets(dag))

        assert [asset.location for asset in found] == [
            "/timetable/__var/asset_condition/objects/0",
            "/timetable/__var/asset_condition/objects/1",
            "/timetable/__var/partition_mapper_config/0/0",
            "/tasks/0/__var/inlets/0/__var",
            "/tasks/0/__var/outlets/0/__var",
            "/tasks/1/__var/partial_kwargs/outlets/0/__var",
        ]
        for asset in found:
            node: Any = dag
            for part in asset.location.strip("/").split("/"):
                node = node[int(part)] if isinstance(node, (list, tuple)) else node[part]
            assert node is asset.fields
        assert [asset.fields["name"] for asset in found] == ["a", "b", "b", "in", "out", "mapped"]

    def test_each_asset_of_a_schedule_in_the_form_an_sdk_writes_is_found_at_its_pointer(self):
        sent = _timetable_envelope(
            "simple.PartitionedAssetTimetable",
            assets={
                "__type": "asset_any",
                "objects": [ORDERS, {"__type": "asset_alias", "name": "al"}, STOCK],
            },
            mappers=[[STOCK, _core("temporal.StartOfDayMapper")], [{"__type": "asset_ref", "name": "r"}, {}]],
        )
        dag = _scheduled("scheduled", sent).data["dag"]

        found = list(iter_declared_assets(dag))

        assert [asset.location for asset in found] == [
            "/timetable/__kwargs/assets/objects/0",
            "/timetable/__kwargs/assets/objects/2",
            "/timetable/__kwargs/mappers/0/0",
        ]
        for asset in found:
            node: Any = dag
            for part in asset.location.strip("/").split("/"):
                node = node[int(part)] if isinstance(node, (list, tuple)) else node[part]
            assert node is asset.fields

    @pytest.mark.parametrize(
        "timetable",
        [
            pytest.param(
                {"__type": "my_plugin.Fiscal", "__kwargs": {"assets": {"__type": "asset", "name": "a"}}},
                id="a timetable of a plugin",
            ),
            pytest.param(
                _timetable_envelope("simple.AssetTriggeredTimetable", assets="a"),
                id="assets that are not a map",
            ),
            pytest.param(_timetable_envelope("simple.AssetTriggeredTimetable"), id="no assets"),
            pytest.param(
                {"__type": f"{TIMETABLES}simple.AssetTriggeredTimetable", "__kwargs": [ORDERS]},
                id="arguments that are not a map",
            ),
            pytest.param(
                {
                    "__type": f"{TIMETABLES}assets.AssetOrTimeSchedule",
                    "__kwargs": {"mappers": [[STOCK, {}]]},
                },
                id="mappers of a timetable that has none",
            ),
        ],
    )
    def test_a_timetable_in_the_sdk_form_that_holds_no_asset_condition_has_no_assets(self, timetable):
        assert list(iter_declared_assets({"timetable": timetable, "tasks": []})) == []

    def test_a_timetable_that_is_not_an_envelope_has_no_assets(self):
        assert list(iter_declared_assets({"timetable": "@daily", "tasks": []})) == []
        assert list(iter_declared_assets({"timetable": None})) == []


class TestDeriveDagDependencies:
    @staticmethod
    def _derive(dag: LazyDeserializedDAG) -> list[dict[str, Any]]:
        ctx = PostParseContext(bundle_name=BUNDLE_NAME, dag_file_rel_path="dag.native")
        DeriveDagDependencies().apply(dag.data, DagSerialization.validate_serialized_dag(dag.data), ctx)
        return dag.data["dag"]["dag_dependencies"]

    def test_a_dag_gets_the_dependencies_a_python_dag_gets(self):
        orders, daily = Asset("orders", "gs://b/orders"), AssetAlias("daily")
        python_dag = _python_dag(
            "pipeline",
            schedule=[orders, daily, Asset.ref(name="raw"), Asset.ref(uri="gs://b/raw")],
            outlets=[orders, daily, Asset.ref(name="out")],
        )
        expected = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]

        assert {d["dependency_type"] for d in expected} == {
            "asset",
            "asset-alias",
            "asset-name-ref",
            "asset-uri-ref",
        }
        assert self._derive(_sdk_dag(python_dag)) == expected

    def test_the_outlets_of_a_mapped_task_are_a_dependency_too(self):
        with DAG("mapped", schedule=None) as python_dag:
            BashOperator.partial(
                task_id="produce", outlets=[Asset("orders", "gs://b/orders"), AssetAlias("daily")]
            ).expand(bash_command=["a", "b"])
        expected = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]

        assert len(expected) == 2
        assert self._derive(_sdk_dag(python_dag)) == expected

    def test_the_dependencies_the_sdk_wrote_are_kept_without_duplicates(self):
        python_dag = _python_dag(
            "pipeline", schedule=[Asset("a", "gs://b/a")], outlets=[Asset("a", "gs://b/a")]
        )
        expected = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]
        trigger = {
            "source": "pipeline",
            "target": "downstream",
            "label": "start",
            "dependency_type": "trigger",
            "dependency_id": "start",
        }
        dag = _sdk_dag(python_dag)
        dag.data["dag"]["dag_dependencies"] = [trigger, *expected]

        deps = self._derive(dag)

        assert len(deps) == len(expected) + 1
        assert trigger in deps
        assert deps == sorted([trigger, *expected], key=lambda d: (d["source"], d["target"], d["label"]))

    def test_a_dag_without_assets_keeps_the_dependencies_the_sdk_wrote(self):
        trigger = {
            "source": "plain",
            "target": "downstream",
            "label": "start",
            "dependency_type": "trigger",
            "dependency_id": "start",
        }
        dag = _sdk_dag(_python_dag("plain"))
        dag.data["dag"]["dag_dependencies"] = [trigger]

        assert self._derive(dag) == [trigger]

    def test_a_dag_without_any_dependency_has_an_empty_list(self):
        dag = _sdk_dag(_python_dag("plain"))
        del dag.data["dag"]["dag_dependencies"]

        assert self._derive(dag) == []

    def test_the_dependencies_name_the_normalized_uri(self):
        python_dag = _python_dag(
            "pipeline", schedule=[Asset("a", "gs://b/a")], outlets=[Asset("a", "gs://b/a")]
        )
        expected = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]
        dag = _sdk_dag(python_dag)
        for asset in iter_declared_assets(dag.data["dag"]):
            asset.fields["uri"] = "GS://b/a/"

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "pipeline")["dag_dependencies"] == expected


class TestRealSidecar:
    """A real parse-time sidecar process, which the forked test process inherits the patches of."""

    def test_the_assets_of_a_file_are_normalized_by_the_sidecar(self, tmp_path):
        dag = _sdk_dag(_python_dag("producer", schedule=[Asset("a")], outlets=[Asset("a"), Asset("b")]))
        for asset in iter_declared_assets(dag.data["dag"]):
            asset.fields["uri"] = f"HTTP://example.com/{asset.fields['name']}/?b=2&a=1"

        with fake_coordinator(), patch.object(FakeCoordinator, "parse_dag", autospec=True) as parse_dag:
            parse_dag.side_effect = play_runtime(
                lambda request, comms: DagFileParsingResult(fileloc=request.file, serialized_dags=[dag])
            )
            result = LangSDKDagFileProcessorProcess.run(
                path=write_native_file(tmp_path / "dag.native"),
                bundle_path=tmp_path,
                bundle_name=BUNDLE_NAME,
                dag_file_rel_path="dag.native",
                logger=structlog.get_logger(),
            )

        assert result.import_errors is None
        [stored] = result.serialized_dags
        tasks = stored.data["dag"]["tasks"][0]["__var"]
        assert [o["__var"]["uri"] for o in tasks["outlets"]] == [
            "http://example.com/a?a=1&b=2",
            "http://example.com/b?a=1&b=2",
        ]
        assert {d["dependency_type"] for d in stored.data["dag"]["dag_dependencies"]} == {"asset"}
        assert len(stored.data["dag"]["dag_dependencies"]) == 3

    def test_the_watchers_of_a_file_are_built_by_the_sidecar(self, tmp_path):
        dag = _sdk_dag(_python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
            "queue": "fast",
        }

        with fake_coordinator(), patch.object(FakeCoordinator, "parse_dag", autospec=True) as parse_dag:
            parse_dag.side_effect = play_runtime(
                lambda request, comms: DagFileParsingResult(fileloc=request.file, serialized_dags=[dag])
            )
            result = LangSDKDagFileProcessorProcess.run(
                path=write_native_file(tmp_path / "dag.native"),
                bundle_path=tmp_path,
                bundle_name=BUNDLE_NAME,
                dag_file_rel_path="dag.native",
                logger=structlog.get_logger(),
            )

        assert result.import_errors is None
        [stored] = result.serialized_dags
        [watcher] = stored.data["dag"]["timetable"]["__var"]["asset_condition"]["objects"][0]["watchers"]
        assert watcher["trigger"] == {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
            "queue": "fast",
        }

    @pytest.mark.usefixtures("plugin_timetable")
    def test_the_timetable_of_a_file_is_built_by_the_sidecar(self, tmp_path):
        inner = {"__type": PLUGIN_TIMETABLE, "__kwargs": {"cron": "0 5 * * *", "timezone": "UTC"}}
        sent = _timetable_envelope("assets.AssetOrTimeSchedule", assets=BOTH, timetable=inner)
        dag = _scheduled("scheduled", sent)

        with fake_coordinator(), patch.object(FakeCoordinator, "parse_dag", autospec=True) as parse_dag:
            parse_dag.side_effect = play_runtime(
                lambda request, comms: DagFileParsingResult(fileloc=request.file, serialized_dags=[dag])
            )
            result = LangSDKDagFileProcessorProcess.run(
                path=write_native_file(tmp_path / "dag.native"),
                bundle_path=tmp_path,
                bundle_name=BUNDLE_NAME,
                dag_file_rel_path="dag.native",
                logger=structlog.get_logger(),
            )

        assert result.import_errors is None
        [stored] = result.serialized_dags
        assert stored.data["dag"]["timetable"] == encode_timetable(
            AssetOrTimeSchedule(
                assets=PYTHON_ORDERS & PYTHON_STOCK,
                timetable=ScheduledRuntimePartitionTimetable("0 5 * * *", timezone="UTC"),
            )
        )
