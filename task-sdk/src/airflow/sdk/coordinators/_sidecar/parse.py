#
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
"""The Python sidecar of a Dag processor parsing the Dag file of a language SDK: its jobs, and its target."""

from __future__ import annotations

from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import parse as parse_job
from airflow.sdk.coordinators._sidecar.process import serve


def build_parse_sidecar_app() -> SidecarApp:
    """Build the app of a parse sidecar from the routers of the jobs it runs."""
    return SidecarApp.build(parse_job.router)


def run_parse_sidecar() -> None:
    """Serve the calls of a parse sidecar, as the target of its process."""
    serve(build_parse_sidecar_app(), SidecarContext())
