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

import pytest

from airflow.sdk import DAG, BaseOperator, LangSdkProviderOperator
from airflow.sdk.bases.lang_sdk_provider_operator import LangSdkProviderOperator as BaseModuleClass
from airflow.sdk.exceptions import AirflowFailException


class ListOperator(LangSdkProviderOperator):
    """Written the way the wrapper generator writes a class."""

    template_fields = ("bucket", "prefix")
    operator_params = ("bucket", "prefix", "limit")

    def __init__(self, *, bucket: str, prefix: str = "", limit: int | None = None, **kwargs) -> None:
        super().__init__(**kwargs)
        self.bucket = bucket
        self.prefix = prefix
        self.limit = limit


class WaitForKeySensor(ListOperator):
    _is_sensor = True


def test_is_exported_from_the_sdk():
    assert LangSdkProviderOperator is BaseModuleClass
    assert issubclass(LangSdkProviderOperator, BaseOperator)


def test_is_a_stub_that_keeps_its_arguments():
    op = ListOperator(task_id="list", bucket="b", prefix="p/", limit=3)

    assert op.is_stub is True
    assert (op.bucket, op.prefix, op.limit) == ("b", "p/", 3)
    assert op.operator_params == ("bucket", "prefix", "limit")


def test_base_class_has_no_arguments():
    assert LangSdkProviderOperator.operator_params == ()


def test_execute_fails_without_a_retry_and_names_the_queue_setting():
    op = ListOperator(task_id="list", bucket="b")

    with pytest.raises(
        AirflowFailException, match=r"ListOperator is implemented in a Lang SDK.*queue_to_coordinator"
    ):
        op.execute({})


def test_cannot_be_mapped():
    with pytest.raises(TypeError, match="ListOperator is implemented in a Lang SDK and cannot be mapped"):
        ListOperator.partial(task_id="list")


def test_result_of_another_task_in_a_template_field_adds_an_upstream_edge():
    with DAG("lang_sdk_provider_operator_edge", schedule=None):
        producer = BaseOperator(task_id="producer")
        op = ListOperator(task_id="list", bucket="b", prefix=producer.output)

    assert op.upstream_task_ids == {"producer"}


def test_only_a_sensor_serializes_the_sensor_flag():
    assert "_is_sensor" in WaitForKeySensor.get_serialized_fields()
    assert "_is_sensor" not in ListOperator.get_serialized_fields()
