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

# Generated from ts-sdk/providers/amazon/operator-spec.json by
# scripts/ci/lang_sdk_providers/generate_python_wrappers.py. Do not edit by hand.

from __future__ import annotations

from airflow.sdk import LangSdkProviderOperator


class S3KeySensor(LangSdkProviderOperator):
    """The ``S3KeySensor`` operator, which a Lang SDK implements."""

    template_fields = ("aws_conn_id", "bucket_key", "bucket_name")
    operator_params = ("bucket_key", "bucket_name", "wildcard_match", "aws_conn_id")
    _is_sensor = True
    ui_color = "#e6f1f2"

    def __init__(
        self,
        *,
        bucket_key: list[str] | str,
        bucket_name: str | None = None,
        wildcard_match: bool = False,
        aws_conn_id: str = "aws_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.bucket_key = bucket_key
        self.bucket_name = bucket_name
        self.wildcard_match = wildcard_match
        self.aws_conn_id = aws_conn_id
