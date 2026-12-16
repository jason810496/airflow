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
"""A plugin timetable that TypeScript Dags reference by import path."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from pendulum import UTC, DateTime, Time

from airflow.plugins_manager import AirflowPlugin
from airflow.timetables.base import DagRunInfo, DataInterval, Timetable

if TYPE_CHECKING:
    from airflow.timetables.base import TimeRestriction

_US_HOLIDAYS = {(1, 1), (7, 4), (12, 25)}
_RUN_TIME = Time(6, 0)


class WorkdayTimetable(Timetable):
    """Run on weekdays at 06:00 UTC, skipping fixed US holidays, ``grace`` after the interval ends."""

    def __init__(
        self,
        holidays: str = "us",
        grace: timedelta = timedelta(0),
        not_before: datetime | None = None,
        labels: dict[str, str] | None = None,
    ) -> None:
        if holidays not in ("us", "none"):
            raise ValueError(f"holidays must be 'us' or 'none', not {holidays!r}")
        self.holidays = holidays
        self.grace = grace
        self.not_before = not_before
        self.labels = labels or {}

    @property
    def summary(self) -> str:
        return f"Workdays at 06:00 UTC ({self.holidays} holidays, grace {self.grace})"

    def serialize(self) -> dict[str, Any]:
        return {
            "holidays": self.holidays,
            "grace_seconds": self.grace.total_seconds(),
            "not_before": self.not_before.isoformat() if self.not_before else None,
            "labels": self.labels,
        }

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> WorkdayTimetable:
        not_before = datetime.fromisoformat(data["not_before"]) if data["not_before"] else None
        return cls(data["holidays"], timedelta(seconds=data["grace_seconds"]), not_before, data["labels"])

    def _is_workday(self, day: DateTime) -> bool:
        if day.weekday() in (5, 6):
            return False
        return not (self.holidays == "us" and (day.month, day.day) in _US_HOLIDAYS)

    def _workday_at_or_after(self, moment: DateTime) -> DateTime:
        day = DateTime.combine(moment.date(), _RUN_TIME).replace(tzinfo=UTC)
        if day < moment:
            day = day.add(days=1)
        while not self._is_workday(day):
            day = day.add(days=1)
        return day

    def _info(self, start: DateTime) -> DagRunInfo:
        end = start.add(days=1)
        return DagRunInfo(run_after=end + self.grace, data_interval=DataInterval(start=start, end=end))

    def infer_manual_data_interval(self, *, run_after: DateTime) -> DataInterval:
        start = self._workday_at_or_after(run_after - timedelta(days=1))
        return DataInterval(start=start, end=start.add(days=1))

    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction: TimeRestriction,
    ) -> DagRunInfo | None:
        if last_automated_data_interval is not None:
            moment = last_automated_data_interval.start.add(days=1)
        elif restriction.earliest is None:
            return None
        elif restriction.catchup:
            moment = restriction.earliest
        else:
            moment = max(restriction.earliest, DateTime.now(UTC))
        if self.not_before is not None:
            moment = max(moment, DateTime.instance(self.not_before))
        start = self._workday_at_or_after(moment)
        if restriction.latest is not None and start > restriction.latest:
            return None
        return self._info(start)


class TimetablesPlugin(AirflowPlugin):
    """Register ``WorkdayTimetable``, so a Dag can name it in ``timetableRef``."""

    name = "ts_example_timetables"
    timetables = [WorkdayTimetable]
