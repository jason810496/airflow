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


class S3CreateObjectOperator(LangSdkProviderOperator):
    """The ``S3CreateObjectOperator`` operator, which a Lang SDK implements."""

    template_fields = ("aws_conn_id", "data", "s3_bucket", "s3_key")
    operator_params = ("s3_bucket", "s3_key", "data", "replace", "aws_conn_id")

    def __init__(
        self,
        *,
        s3_bucket: str | None = None,
        s3_key: str,
        data: str,
        replace: bool = False,
        aws_conn_id: str = "aws_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.data = data
        self.replace = replace
        self.aws_conn_id = aws_conn_id


class S3ListOperator(LangSdkProviderOperator):
    """The ``S3ListOperator`` operator, which a Lang SDK implements."""

    template_fields = ("aws_conn_id", "bucket", "delimiter", "prefix")
    operator_params = ("bucket", "prefix", "delimiter", "aws_conn_id")
    ui_color = "#ffd700"

    def __init__(
        self,
        *,
        bucket: str,
        prefix: str = "",
        delimiter: str = "",
        aws_conn_id: str = "aws_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.bucket = bucket
        self.prefix = prefix
        self.delimiter = delimiter
        self.aws_conn_id = aws_conn_id


class S3ReadObjectOperator(LangSdkProviderOperator):
    """The ``S3ReadObjectOperator`` operator, which a Lang SDK implements."""

    template_fields = ("aws_conn_id", "s3_bucket", "s3_key")
    operator_params = ("s3_bucket", "s3_key", "aws_conn_id")

    def __init__(
        self,
        *,
        s3_bucket: str | None = None,
        s3_key: str,
        aws_conn_id: str = "aws_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.aws_conn_id = aws_conn_id
