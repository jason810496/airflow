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

from unittest import mock

import pytest
from jsonschema import FormatChecker

from airflow.sdk import DAG, BaseOperator
from airflow.serialization.definitions.notset import NOTSET
from airflow.serialization.definitions.param import SerializedParam
from airflow.serialization.serialized_objects import DagSerialization


class TestSerializedParam:
    def test_resolve_no_schema(self):
        """Test resolve when no schema is provided."""
        assert SerializedParam(default=42).resolve() == 42

    @pytest.mark.parametrize(
        "duration",
        [
            pytest.param("PT15M", id="minutes-only"),
            pytest.param("P1Y", id="years-only"),
            pytest.param("P1W", id="weeks-only"),
            pytest.param("P1D", id="days-only"),
            pytest.param("PT1H", id="hours-only"),
            pytest.param("PT30S", id="seconds-only"),
            pytest.param("P1DT2H", id="days-and-hours"),
            pytest.param("P1Y2M3DT4H5M6S", id="full-duration"),
            pytest.param("PT1.5H", id="fractional-hours-dot"),
        ],
    )
    def test_string_duration_format(self, duration):
        """Test valid ISO 8601 duration strings."""
        assert SerializedParam(duration, type="string", format="duration").resolve(raises=True) == duration

    @pytest.mark.parametrize(
        "duration",
        [
            pytest.param("P", id="bare-P"),
            pytest.param("PT", id="bare-PT"),
            pytest.param("invalid", id="plain-text"),
            pytest.param("15M", id="missing-P-prefix"),
            pytest.param("1Y2M", id="no-P-prefix"),
        ],
    )
    def test_string_duration_format_error(self, duration):
        """Test invalid ISO 8601 duration strings."""
        with pytest.raises(Exception, match="is not a 'duration'"):
            SerializedParam(duration, type="string", format="duration").resolve(raises=True)

    @mock.patch.dict(FormatChecker.checkers)
    def test_string_datetime_validated_without_rfc3339_validator(self):
        """A default install has no rfc3339-validator, so jsonschema registers no date-time checker."""
        FormatChecker.checkers.pop("date-time", None)
        with pytest.raises(Exception, match="is not a 'date-time'"):
            SerializedParam("garbage", type="string", format="date-time").resolve(raises=True)
        assert SerializedParam("2024-01-01t00:00:00z", type="string", format="date-time").resolve()

    @pytest.mark.parametrize("value", ["2024-01-01T00:00:00", "2024-01-01 00:00:00+00:00"])
    def test_string_iso8601_datetime_accepted_unchanged(self, value, recwarn):
        assert SerializedParam(value, type="string", format="date-time").resolve(raises=True) == value
        assert not recwarn.list


def _ts_sdk_param(default, schema: dict, source: str | None) -> dict:
    return {
        "__class": "airflow.sdk.definitions.param.Param",
        "default": default,
        "description": None,
        "schema": {"__type": "dict", "__var": schema},
        "source": source,
    }


def test_params_a_language_sdk_writes_keep_a_required_param_without_a_value():
    class NoopOperator(BaseOperator):
        def execute(self, context):
            return None

    with DAG("ts_params", schedule=None) as dag:
        NoopOperator(task_id="t")
    payload = DagSerialization.to_dict(dag)
    required = {"__type": "arg_not_set", "__var": None}
    payload["dag"]["params"] = [
        ["region", _ts_sdk_param("us", {"enum": ["us", "eu"]}, None)],
        ["owner", _ts_sdk_param(required, {"type": "string"}, None)],
        ["note", _ts_sdk_param(None, {}, None)],
    ]
    payload["dag"]["tasks"][0]["__var"]["params"] = [
        ["region", _ts_sdk_param("eu", {}, "task")],
        ["owner", _ts_sdk_param(required, {"type": "string"}, "dag")],
    ]

    deserialized = DagSerialization.from_dict(payload)

    assert list(deserialized.params) == ["region", "owner", "note"]
    assert deserialized.params.get_param("owner").value is NOTSET
    assert deserialized.params.get_param("owner").schema == {"type": "string"}
    assert deserialized.params.get_param("note").value is None
    assert deserialized.params.get_param("region").schema == {"enum": ["us", "eu"]}
    task_params = deserialized.task_dict["t"].params
    assert task_params.get_param("owner").value is NOTSET
    assert task_params.get_param("owner").source == "dag"
    assert task_params.get_param("region").value == "eu"
    assert task_params.get_param("region").source == "task"
