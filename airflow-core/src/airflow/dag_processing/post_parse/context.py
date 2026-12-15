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

from typing import TYPE_CHECKING, Any

import attrs

from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuiltPartitionMapper,
    BuiltTimetable,
    BuiltWatcherTrigger,
    NormalizedAssetUri,
    RequestError,
)

if TYPE_CHECKING:
    from airflow.dag_processing.bundles.base import BundleParseContext

SidecarReply = NormalizedAssetUri | BuiltTimetable | BuiltPartitionMapper | BuiltWatcherTrigger
"""What the Python sidecar answers a request with, when the request succeeds."""


class SidecarRequestFailed(Exception):
    """The Python sidecar could not answer a request of a step, which is an import error for its Dag."""


@attrs.define(kw_only=True)
class PostParseContext:
    """What the steps of one Dag file's parse share."""

    bundle_name: str
    dag_file_rel_path: str
    bundle_config: BundleParseContext | None = None
    results: dict[tuple[str, str], Any] = attrs.field(factory=dict)
    """Step results that are not JSON, keyed by ``(dag_id, name)``."""
    sidecar_results: dict[tuple[str, str], SidecarReply | RequestError] = attrs.field(factory=dict)
    """The answer of the Python sidecar to each request, keyed by ``(dag_id, location)``."""

    def sidecar_result(self, dag_id: str, location: str) -> SidecarReply:
        """
        Return the answer of the Python sidecar to the request of *dag_id* at *location*.

        :raises SidecarRequestFailed: when the sidecar could not answer the request.
        :raises KeyError: when no step of the Dag asked for it, or the sidecar has not answered yet.
        """
        try:
            result = self.sidecar_results[(dag_id, location)]
        except KeyError:
            raise KeyError(f"No Python sidecar request of Dag {dag_id!r} at {location!r}") from None
        if isinstance(result, RequestError):
            raise SidecarRequestFailed(result.error)
        return result
