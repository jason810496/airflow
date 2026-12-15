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
"""
The requests that the steps of a Dag file send the parse-time Python sidecar, and how their answers return.

The Dag processor collects the requests of every Dag in the file, drops the ones that differ only in where
they sit, and sends the rest in one call. A step then reads its answer with ``PostParseContext.sidecar_result``.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import attrs

if TYPE_CHECKING:
    from collections.abc import Sequence

    from airflow.dag_processing.post_parse.context import SidecarReply
    from airflow.dag_processing.post_parse.steps import RawDagStep
    from airflow.sdk.coordinators._sidecar.jobs.parse import ParseReplies, RequestError, SidecarRequest
    from airflow.serialization.serialized_objects import LazyDeserializedDAG


@attrs.frozen
class ParseRequests:
    """The requests of one Dag file, without duplicates, and which Dag asked for each at which location."""

    requests: list[SidecarRequest]
    """The distinct requests, in the order a step first asked for them."""
    indices: dict[tuple[str, str], int]
    """The position in ``requests`` of the request each ``(dag_id, location)`` asked for."""
    errors: dict[int, Exception]
    """The error of the step of the Dag at this position in the file that could not say what it asks."""


def collect_requests(dags: Sequence[LazyDeserializedDAG], steps: Sequence[RawDagStep]) -> ParseRequests:
    """Collect what the *steps* ask of the sidecar for every Dag, which is nothing for most files."""
    requests: list[SidecarRequest] = []
    positions: dict[str, int] = {}
    indices: dict[tuple[str, str], int] = {}
    errors: dict[int, Exception] = {}
    for position, dag in enumerate(dags):
        try:
            dag_id = dag.dag_id
            asked = [request for step in steps for request in step.sidecar_requests(dag.data)]
            keys = [(dag_id, request.location) for request in asked]
            if clash := next((key for key in keys if keys.count(key) > 1 or key in indices), None):
                raise ValueError(f"Two Python sidecar requests of Dag {clash[0]!r} point at {clash[1]!r}")
        except Exception as e:
            errors[position] = e
            continue
        for request in asked:
            identity = json.dumps(request.model_dump(mode="json", exclude={"location"}), sort_keys=True)
            if identity not in positions:
                positions[identity] = len(requests)
                requests.append(request)
            indices[(dag_id, request.location)] = positions[identity]
    return ParseRequests(requests=requests, indices=indices, errors=errors)


def read_replies(
    requests: ParseRequests, replies: ParseReplies
) -> dict[tuple[str, str], SidecarReply | RequestError]:
    """
    Return the answer to each ``(dag_id, location)`` that asked for one.

    :raises ValueError: when the sidecar did not answer every request.
    """
    if len(replies.replies) != len(requests.requests):
        raise ValueError(f"Got {len(replies.replies)} replies for {len(requests.requests)} requests")
    return {key: replies.replies[index] for key, index in requests.indices.items()}
