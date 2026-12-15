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
"""
The asset state store backend job of the Python sidecar, for the tasks of a language SDK runtime.

A Python task runs ``[workers] state_store_backend`` in its own process, around its asset state calls. A
runtime cannot load a Python backend, so the supervisor has the task's sidecar run each backend hook as one
call. The supervisor makes the Execution API call itself, and orders the hooks around it as
``AssetStateStoreAccessor`` does.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar, Literal

from pydantic import BaseModel, Field, JsonValue

from airflow.sdk._shared.state import AssetScope
from airflow.sdk.configuration import conf
from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallError
from airflow.sdk.execution_time.context import _get_worker_state_store_backend, _wrap_external_ref

if TYPE_CHECKING:
    from airflow.sdk._shared.state import BaseStoreBackend
    from airflow.sdk.coordinators._sidecar.context import SidecarContext

_BACKEND_TIMEOUT = 60.0
"""Seconds that one backend hook may take."""


class AssetStateStoreBackendError(SidecarCallError):
    """An asset state store backend call failed in the Python sidecar, or was never answered."""


class AssetStateKey(BaseModel):
    """The asset that a state call is about, addressed by name or by URI as the runtime addressed it."""

    name: str | None = None
    uri: str | None = None

    def to_scope(self) -> AssetScope:
        return AssetScope(name=self.name, uri=self.uri)


class AssetStateValue(BaseModel):
    """The reply to a backend call: the value for the database or for the runtime, or None for a delete."""

    value: JsonValue = Field(default=None, repr=False)


class _BackendCall:
    error_type: ClassVar[type[SidecarCallError]] = AssetStateStoreBackendError

    def get_timeout(self) -> float:
        return _BACKEND_TIMEOUT


class WrapAssetState(_BackendCall, SidecarCall[AssetStateValue]):
    """Offload ``value`` with the backend, and reply with what to keep in the database: a marker or the value."""

    asset: AssetStateKey
    key: str
    value: JsonValue = Field(repr=False)
    type: Literal["WrapAssetState"] = "WrapAssetState"


class UnwrapAssetState(_BackendCall, SidecarCall[AssetStateValue]):
    """Read the value that the backend keeps under ``ref``, the reference inside a stored marker."""

    ref: str = Field(repr=False)
    type: Literal["UnwrapAssetState"] = "UnwrapAssetState"


class DeleteAssetBackend(_BackendCall, SidecarCall[AssetStateValue]):
    """Delete what the backend keeps for one key of the asset."""

    asset: AssetStateKey
    key: str
    type: Literal["DeleteAssetBackend"] = "DeleteAssetBackend"


class ClearAssetBackend(_BackendCall, SidecarCall[AssetStateValue]):
    """Delete what the backend keeps for every key of the asset."""

    asset: AssetStateKey
    type: Literal["ClearAssetBackend"] = "ClearAssetBackend"


def uses_state_store_backend() -> bool:
    """Whether asset state goes through ``[workers] state_store_backend``, which only the sidecar runs."""
    return bool(conf.get("workers", "state_store_backend", fallback=""))


router = SidecarRouter()
"""Runs the hooks of the worker state store backend for the asset state of a task, one handler per call."""


@router.handles(WrapAssetState)
def wrap(call: WrapAssetState, ctx: SidecarContext) -> AssetStateValue:
    ref = _backend().serialize_asset_state_store_to_ref(
        value=call.value, key=call.key, scope=call.asset.to_scope()
    )
    return AssetStateValue(value=call.value if ref is None else _wrap_external_ref(ref))


@router.handles(UnwrapAssetState)
def unwrap(call: UnwrapAssetState, ctx: SidecarContext) -> AssetStateValue:
    return AssetStateValue(value=_backend().deserialize_asset_state_store_from_ref(call.ref))


@router.handles(DeleteAssetBackend)
def delete(call: DeleteAssetBackend, ctx: SidecarContext) -> AssetStateValue:
    _backend().delete(call.asset.to_scope(), call.key)
    return AssetStateValue()


@router.handles(ClearAssetBackend)
def clear(call: ClearAssetBackend, ctx: SidecarContext) -> AssetStateValue:
    _backend().clear(call.asset.to_scope())
    return AssetStateValue()


def _backend() -> BaseStoreBackend:
    if (backend := _get_worker_state_store_backend()) is None:
        raise AssetStateStoreBackendError("[workers] state_store_backend is not set")
    return backend
