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
"""A plugin partition mapper that TypeScript Dags reference by import path."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from airflow.partition_mappers.base import PartitionMapper
from airflow.plugins_manager import AirflowPlugin


class FiscalQuarterMapper(PartitionMapper):
    """Map a ``%Y-%m-%d`` key to its fiscal quarter, such as ``FY2027-Q3``."""

    def __init__(self, start_month: int = 1, prefix: str = "FY", *, max_downstream_keys: int | None = None):
        if not 1 <= start_month <= 12:
            raise ValueError(f"start_month must be between 1 and 12, not {start_month!r}")
        super().__init__(max_downstream_keys=max_downstream_keys)
        self.start_month = start_month
        self.prefix = prefix

    def to_downstream(self, key: str) -> str:
        day = datetime.strptime(key, "%Y-%m-%d")
        quarter = (day.month - self.start_month) % 12 // 3 + 1
        fiscal_year = day.year + (1 if self.start_month > 1 and day.month >= self.start_month else 0)
        return f"{self.prefix}{fiscal_year}-Q{quarter}"

    def serialize(self) -> dict[str, Any]:
        data = {"start_month": self.start_month, "prefix": self.prefix}
        if self.max_downstream_keys is not None:
            data["max_downstream_keys"] = self.max_downstream_keys
        return data

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> FiscalQuarterMapper:
        return cls(data["start_month"], data["prefix"], max_downstream_keys=data.get("max_downstream_keys"))


class PartitionMappersPlugin(AirflowPlugin):
    """Register ``FiscalQuarterMapper``, so a Dag can name it in ``partitionMapperRef``."""

    name = "ts_example_partition_mappers"
    partition_mappers = [FiscalQuarterMapper]
