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
"""A Python retry policy that the retry-policy TypeScript example names with ``retryPolicyRef``."""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING

from airflow.sdk.definitions.retry_policy import RetryDecision, RetryPolicy

if TYPE_CHECKING:
    from airflow.sdk import Context


class StatusPolicy(RetryPolicy):
    """Retry after 3 seconds, unless the Variable ``retry_demo_flag`` has the value ``fail_when_flag``."""

    def __init__(self, fail_when_flag: str = "off") -> None:
        self.fail_when_flag = fail_when_flag

    def evaluate(
        self,
        exception: BaseException,
        try_number: int,
        max_tries: int,
        context: Context | None = None,
    ) -> RetryDecision:
        flag = context["var"]["value"].get("retry_demo_flag", default=None) if context else None
        if flag == self.fail_when_flag:
            return RetryDecision.fail("flag off")
        language = getattr(exception, "language", "python")
        error_type = getattr(exception, "error_types", [type(exception).__name__])[0]
        return RetryDecision.retry(
            delay=timedelta(seconds=3),
            reason=f"{language}:{error_type} try {try_number}/{max_tries} flag={flag}",
        )
