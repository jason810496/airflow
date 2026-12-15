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

import pytest

from airflow.models.deadline_alert import DeadlineAlert as DeadlineAlertModel
from airflow.models.variable import Variable
from airflow.sdk.definitions.callback import AsyncCallback, DeadlineAlertCallback, SyncCallback
from airflow.sdk.definitions.deadline import DeadlineAlert, DeadlineReference
from airflow.sdk.serde import serialize
from airflow.serialization.decoders import (
    decode_deadline_alert,
    decode_deadline_alert_model,
    decode_run_immediately,
    resolve_deadline_alert_interval,
)
from airflow.serialization.definitions.deadline import (
    SerializedDeadlineAlert,
    SerializedReferenceModels,
    SerializedVariableInterval,
)
from airflow.serialization.encoders import encode_deadline_alert, encode_deadline_reference


async def empty_callback_for_deadline():
    pass


def _alert(interval):
    return SerializedDeadlineAlert(
        reference=SerializedReferenceModels.DagRunQueuedAtDeadline(),
        interval=interval,
        callback=None,
    )


class TestDecodeRunImmediately:
    @pytest.mark.parametrize(
        ("stored", "decoded"),
        [
            pytest.param(True, True, id="true"),
            pytest.param(False, False, id="false"),
            pytest.param(30.5, datetime.timedelta(seconds=30.5), id="float seconds"),
            pytest.param(30, datetime.timedelta(seconds=30), id="integer seconds"),
            pytest.param(0, datetime.timedelta(0), id="zero seconds"),
        ],
    )
    def test_a_boolean_stays_and_a_number_of_seconds_is_a_timedelta(self, stored, decoded):
        result = decode_run_immediately(stored)

        assert result == decoded
        assert type(result) is type(decoded)

    def test_a_boolean_is_not_taken_for_a_number_of_seconds(self):
        assert decode_run_immediately(True) is True


class TestResolveDeadlineAlertInterval:
    def test_forwards_session_to_variable_lookup(self, mocker):
        """Both callers resolve intervals while holding an open transaction, so the session they
        pass has to reach ``Variable.get``. See ``resolve_deadline_alert_interval()``."""
        mock_get = mocker.patch.object(Variable, "get", return_value="42")
        session = mocker.MagicMock()

        resolved = resolve_deadline_alert_interval(
            _alert(SerializedVariableInterval(key="test_interval")), session=session
        )

        assert resolved == datetime.timedelta(seconds=42)
        mock_get.assert_called_once_with("test_interval", session=session)

    def test_fixed_interval_is_returned_without_a_variable_lookup(self, mocker):
        mock_get = mocker.patch.object(Variable, "get")

        interval = datetime.timedelta(hours=1)

        assert resolve_deadline_alert_interval(_alert(interval), session=mocker.MagicMock()) == interval
        mock_get.assert_not_called()


class TestDecodeDeadlineAlertModel:
    def test_row_name_is_carried_into_the_serialized_alert(self):
        """The ORM row has a ``name`` column, so a general "decode this row" helper has to read it.

        Neither caller looks at ``.name`` today, which is exactly why dropping it here would go
        unnoticed until a third caller trusts the helper's name.
        """
        row = DeadlineAlertModel(
            name="my_deadline",
            reference=DeadlineReference.DAGRUN_QUEUED_AT.serialize_reference(),
            interval=serialize(datetime.timedelta(hours=1)),
            callback_def=serialize(AsyncCallback(empty_callback_for_deadline)),
        )

        assert decode_deadline_alert_model(row).name == "my_deadline"


def _stored_alert(callback: dict) -> dict:
    return {
        "name": "sla",
        "reference": encode_deadline_reference(DeadlineReference.DAGRUN_QUEUED_AT),
        "interval": serialize(datetime.timedelta(hours=1)),
        "callback": callback,
    }


def _sdk_function(**data) -> dict:
    return {
        "__classname__": "airflow.sdk.definitions.callback.DeadlineAlertCallback",
        "__version__": 0,
        "__data__": {"path": "example.com/reports.Escalate", **data},
    }


class TestDecodeSdkFunctionCallback:
    def test_the_callback_of_a_lang_sdk_dag_is_decoded_by_its_name(self):
        decoded = decode_deadline_alert(_stored_alert(_sdk_function(queue="typescript", executor="celery")))

        assert decoded.callback == DeadlineAlertCallback(
            "example.com/reports.Escalate", queue="typescript", executor="celery"
        )
        assert type(decoded.callback) is DeadlineAlertCallback

    def test_a_queue_and_an_executor_left_out_are_none(self):
        decoded = decode_deadline_alert(_stored_alert(_sdk_function()))

        assert (decoded.callback.queue, decoded.callback.executor) == (None, None)

    @pytest.mark.parametrize(
        "data",
        [
            pytest.param({}, id="neither"),
            pytest.param({"queue": "typescript"}, id="a queue"),
            pytest.param({"queue": "typescript", "executor": "celery"}, id="a queue and an executor"),
        ],
    )
    def test_a_decoded_alert_is_encoded_again_as_it_was_stored(self, data):
        stored = _stored_alert(_sdk_function(**data))

        assert encode_deadline_alert(decode_deadline_alert(stored)) == stored

    @pytest.mark.parametrize(
        ("data", "error"),
        [
            pytest.param({"kwargs": {}}, "Unexpected deadline callback fields: kwargs.", id="kwargs"),
            pytest.param(
                {"queue": 3}, "Deadline callback queue is not a string.", id="a queue that is a number"
            ),
            pytest.param({"path": None}, "Deadline callback payload has no string path.", id="no path"),
        ],
    )
    def test_a_payload_that_is_not_the_stored_form_is_refused(self, data, error):
        stored = _stored_alert(_sdk_function(**data))

        with pytest.raises(ValueError, match=error):
            decode_deadline_alert(stored)

    def test_a_python_dag_still_refuses_the_callback(self):
        with pytest.raises(ValueError, match="Callbacks must be `AsyncCallback` or `SyncCallback`"):
            DeadlineAlert(
                DeadlineReference.DAGRUN_QUEUED_AT,
                datetime.timedelta(hours=1),
                DeadlineAlertCallback("reports.escalate"),  # type: ignore[arg-type]
            )

    def test_the_callbacks_of_a_python_dag_are_decoded_as_before(self):
        sync = SyncCallback(empty_callback_for_deadline, {"a": 1}, executor="celery", queue="fast")

        decoded = decode_deadline_alert(_stored_alert(serialize(sync)))

        assert type(decoded.callback) is SyncCallback
        assert (decoded.callback.executor, decoded.callback.queue) == ("celery", "fast")
