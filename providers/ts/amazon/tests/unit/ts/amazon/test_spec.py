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

import json

import pytest

from airflow.providers.ts.amazon.get_provider_info import get_provider_info
from airflow.sdk import LangSdkProviderOperator
from airflow.sdk.module_loading import import_string

from tests_common.test_utils.paths import AIRFLOW_ROOT_PATH

SPEC_PATH = AIRFLOW_ROOT_PATH / "ts-sdk" / "providers" / "amazon" / "operator-spec.json"
PROVIDER_PATH = AIRFLOW_ROOT_PATH / "providers" / "ts" / "amazon"

needs_spec = pytest.mark.skipif(not SPEC_PATH.is_file(), reason="The TypeScript provider is not in the tree")


def test_get_provider_info():
    provider_info = get_provider_info()

    assert provider_info["package-name"] == "apache-airflow-providers-ts-amazon"
    assert provider_info["operators"][0]["python-modules"] == ["airflow.providers.ts.amazon.operators.s3"]
    assert provider_info["sensors"][0]["python-modules"] == ["airflow.providers.ts.amazon.sensors.s3"]


@needs_spec
def test_every_operator_of_the_spec_has_a_wrapper_with_the_same_arguments():
    spec = json.loads(SPEC_PATH.read_text())

    for class_path, operator in spec["operators"].items():
        wrapper = import_string(class_path)

        assert issubclass(wrapper, LangSdkProviderOperator), class_path
        assert list(wrapper.operator_params) == list(operator["args"]["properties"]), class_path
        assert set(wrapper.template_fields) == set(operator["template_fields"]), class_path
        assert wrapper._is_sensor is operator["is_sensor"], class_path


@needs_spec
def test_the_provider_package_declares_the_modules_of_the_spec():
    spec = json.loads(SPEC_PATH.read_text())
    modules = {class_path.rsplit(".", 1)[0] for class_path in spec["operators"]}
    info = get_provider_info()

    declared = {
        module
        for kind in ("operators", "sensors")
        for entry in info[kind]
        for module in entry["python-modules"]
    }

    assert declared == modules
    for module in modules:
        assert (PROVIDER_PATH / "src" / f"{module.replace('.', '/')}.py").is_file()
