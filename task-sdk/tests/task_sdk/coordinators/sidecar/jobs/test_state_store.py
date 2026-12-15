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
"""How the sidecar runs the worker state store backend for the asset state of a language SDK task."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.comms import SidecarCallDone, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import assets, xcom
from airflow.sdk.coordinators._sidecar.jobs.state_store import (
    AssetStateKey,
    AssetStateStoreBackendError,
    AssetStateValue,
    ClearAssetBackend,
    DeleteAssetBackend,
    UnwrapAssetState,
    WrapAssetState,
    clear,
    delete,
    router,
    unwrap,
    uses_state_store_backend,
    wrap,
)
from airflow.sdk.coordinators._sidecar.process import answer_call, read_reply
from airflow.sdk.execution_time.context import (
    AssetStateStoreAccessor,
    _get_worker_state_store_backend,
    _wrap_external_ref,
)
from airflow.sdk.state import AssetScope, BaseStoreBackend

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_CTX = SidecarContext()
_BACKEND = "airflow.sdk.coordinators._sidecar.jobs.state_store._get_worker_state_store_backend"
_ACCESSOR_BACKEND = "airflow.sdk.execution_time.context._get_worker_state_store_backend"
_BY_NAME = AssetStateKey(name="orders")
_BY_URI = AssetStateKey(uri="s3://bucket/orders")


@pytest.fixture
def backend():
    """A backend that offloads every value but "inline", under a reference built from the asset and key."""
    objects: dict[str, object] = {}
    backend = MagicMock(spec=BaseStoreBackend)

    def serialize(*, value, key, scope):
        if value == "inline":
            return None
        ref = f"{scope.name or scope.uri}/{key}"
        objects[ref] = value
        return ref

    backend.serialize_asset_state_store_to_ref.side_effect = serialize
    backend.deserialize_asset_state_store_from_ref.side_effect = objects.__getitem__
    backend.objects = objects
    with (
        patch(_BACKEND, autospec=True, return_value=backend),
        patch(_ACCESSOR_BACKEND, autospec=True, return_value=backend),
    ):
        yield backend


def test_the_job_takes_the_four_backend_calls_next_to_the_other_jobs():
    assert dict(router.handlers) == {
        WrapAssetState: wrap,
        UnwrapAssetState: unwrap,
        DeleteAssetBackend: delete,
        ClearAssetBackend: clear,
    }
    assert SidecarApp.build(xcom.router, assets.router, router).call_types == (
        *xcom.router.handlers,
        *assets.router.handlers,
        *router.handlers,
    )


@pytest.mark.parametrize(
    ("asset", "scope"),
    [
        pytest.param(_BY_NAME, AssetScope(name="orders"), id="by-name"),
        pytest.param(_BY_URI, AssetScope(uri="s3://bucket/orders"), id="by-uri"),
    ],
)
def test_the_scope_names_the_asset_as_the_runtime_addressed_it(asset, scope):
    assert asset.to_scope() == scope


class TestWrap:
    def test_a_value_the_backend_offloads_becomes_a_marker_with_its_reference(self, backend):
        stored = wrap(WrapAssetState(asset=_BY_NAME, key="watermark", value={"rows": 3}), _CTX)

        assert stored == AssetStateValue(value=_wrap_external_ref("orders/watermark"))
        assert backend.objects == {"orders/watermark": {"rows": 3}}

    def test_a_value_the_backend_keeps_inline_stays_the_value(self, backend):
        stored = wrap(WrapAssetState(asset=_BY_NAME, key="watermark", value="inline"), _CTX)

        assert stored == AssetStateValue(value="inline")
        assert backend.objects == {}

    @pytest.mark.parametrize(
        ("asset", "scope"),
        [
            pytest.param(_BY_NAME, AssetScope(name="orders"), id="by-name"),
            pytest.param(_BY_URI, AssetScope(uri="s3://bucket/orders"), id="by-uri"),
        ],
    )
    def test_the_backend_gets_the_value_the_key_and_the_scope(self, backend, asset, scope):
        wrap(WrapAssetState(asset=asset, key="watermark", value=[1, 2]), _CTX)

        backend.serialize_asset_state_store_to_ref.assert_called_once_with(
            value=[1, 2], key="watermark", scope=scope
        )

    @pytest.mark.parametrize("value", [{"rows": 3}, "inline", [1, {"a": None}], 7, True])
    @pytest.mark.parametrize("asset", [_BY_NAME, _BY_URI], ids=["by-name", "by-uri"])
    def test_the_stored_value_is_what_a_python_task_stores(self, backend, asset, value):
        accessor = AssetStateStoreAccessor(name=asset.name, uri=asset.uri)

        python_stored = accessor._build_set_message("watermark", value).value
        stored = wrap(WrapAssetState(asset=asset, key="watermark", value=value), _CTX)

        assert stored.value == python_stored

    def test_a_backend_that_raises_fails_the_call(self, backend):
        backend.serialize_asset_state_store_to_ref.side_effect = OSError("bucket is gone")
        call = WrapAssetState(asset=_BY_NAME, key="watermark", value={"rows": 3})

        failed = answer_call(router.handlers[WrapAssetState], call, _CTX)

        assert failed == SidecarCallFailed(error="OSError: bucket is gone")


class TestUnwrap:
    def test_the_value_comes_from_the_backend(self, backend):
        backend.objects["orders/watermark"] = {"rows": 3}

        assert unwrap(UnwrapAssetState(ref="orders/watermark"), _CTX) == AssetStateValue(value={"rows": 3})
        backend.deserialize_asset_state_store_from_ref.assert_called_once_with("orders/watermark")

    @pytest.mark.parametrize("value", [{"rows": 3}, [1, {"a": None}], "text", 7, 1.5, False])
    def test_a_value_survives_a_wrap_and_an_unwrap(self, backend, value):
        stored = wrap(WrapAssetState(asset=_BY_NAME, key="watermark", value=value), _CTX).value
        ref = stored["__airflow_state_ref__"]

        assert unwrap(UnwrapAssetState(ref=ref), _CTX).value == value

    def test_a_reference_the_backend_cannot_read_fails_the_call(self, backend):
        call = UnwrapAssetState(ref="orders/missing")

        failed = answer_call(router.handlers[UnwrapAssetState], call, _CTX)

        assert failed == SidecarCallFailed(error="KeyError: 'orders/missing'")

    def test_a_value_that_is_not_json_fails_the_call(self, backend):
        backend.deserialize_asset_state_store_from_ref.side_effect = None
        backend.deserialize_asset_state_store_from_ref.return_value = object()
        call = UnwrapAssetState(ref="orders/watermark")

        failed = answer_call(router.handlers[UnwrapAssetState], call, _CTX)

        assert isinstance(failed, SidecarCallFailed)
        assert failed.error.startswith("ValidationError")


class TestDeleteAndClear:
    @pytest.mark.parametrize(
        ("asset", "scope"),
        [
            pytest.param(_BY_NAME, AssetScope(name="orders"), id="by-name"),
            pytest.param(_BY_URI, AssetScope(uri="s3://bucket/orders"), id="by-uri"),
        ],
    )
    def test_delete_removes_one_key_of_the_asset_from_the_backend(self, backend, asset, scope):
        reply = delete(DeleteAssetBackend(asset=asset, key="watermark"), _CTX)

        assert reply == AssetStateValue()
        backend.delete.assert_called_once_with(scope, "watermark")
        backend.clear.assert_not_called()

    @pytest.mark.parametrize(
        ("asset", "scope"),
        [
            pytest.param(_BY_NAME, AssetScope(name="orders"), id="by-name"),
            pytest.param(_BY_URI, AssetScope(uri="s3://bucket/orders"), id="by-uri"),
        ],
    )
    def test_clear_removes_every_key_of_the_asset_from_the_backend(self, backend, asset, scope):
        reply = clear(ClearAssetBackend(asset=asset), _CTX)

        assert reply == AssetStateValue()
        backend.clear.assert_called_once_with(scope)
        backend.delete.assert_not_called()

    def test_a_backend_that_raises_fails_the_call(self, backend):
        backend.delete.side_effect = PermissionError("read-only bucket")
        call = DeleteAssetBackend(asset=_BY_NAME, key="watermark")

        failed = answer_call(router.handlers[DeleteAssetBackend], call, _CTX)

        assert failed == SidecarCallFailed(error="PermissionError: read-only bucket")


class TestWithoutABackend:
    @pytest.mark.parametrize(
        ("call", "handler"),
        [
            pytest.param(WrapAssetState(asset=_BY_NAME, key="k", value=1), WrapAssetState, id="wrap"),
            pytest.param(UnwrapAssetState(ref="r"), UnwrapAssetState, id="unwrap"),
            pytest.param(DeleteAssetBackend(asset=_BY_NAME, key="k"), DeleteAssetBackend, id="delete"),
            pytest.param(ClearAssetBackend(asset=_BY_NAME), ClearAssetBackend, id="clear"),
        ],
    )
    def test_a_call_fails_when_no_backend_is_set(self, call, handler):
        with patch(_BACKEND, autospec=True, return_value=None):
            failed = answer_call(router.handlers[handler], call, _CTX)

        assert failed == SidecarCallFailed(
            error="AssetStateStoreBackendError: [workers] state_store_backend is not set"
        )

    def test_a_backend_that_cannot_be_loaded_fails_the_call_with_the_reason(self):
        call = WrapAssetState(asset=_BY_NAME, key="k", value=1)
        _get_worker_state_store_backend.cache_clear()
        try:
            with conf_vars({("workers", "state_store_backend"): "no_such_module.MissingBackend"}):
                failed = answer_call(router.handlers[WrapAssetState], call, _CTX)
        finally:
            _get_worker_state_store_backend.cache_clear()

        assert isinstance(failed, SidecarCallFailed)
        assert "Could not load worker state backend 'no_such_module.MissingBackend'" in failed.error


@pytest.mark.parametrize(
    ("setting", "expected"),
    [
        pytest.param(None, False, id="unset"),
        pytest.param("", False, id="empty"),
        pytest.param("my.module.Backend", True, id="set"),
    ],
)
def test_the_backend_is_used_when_the_worker_setting_names_one(setting, expected):
    with conf_vars({("workers", "state_store_backend"): setting}):
        assert uses_state_store_backend() is expected


def test_the_reply_round_trips_through_a_sidecar_answer(backend):
    call = WrapAssetState(asset=_BY_URI, key="watermark", value={"rows": 3})

    done = answer_call(router.handlers[WrapAssetState], call, _CTX)

    assert isinstance(done, SidecarCallDone)
    assert read_reply(call, done) == AssetStateValue(value=_wrap_external_ref("s3://bucket/orders/watermark"))


def test_the_calls_have_a_timeout_and_hide_the_values_and_references():
    calls = [
        WrapAssetState(asset=_BY_NAME, key="k", value={"password": "hunter2"}),
        UnwrapAssetState(ref="s3://secret-bucket/key"),
    ]

    for call in calls:
        assert call.get_timeout() == 60.0
        assert type(call).error_type is AssetStateStoreBackendError
    assert "hunter2" not in repr(calls[0])
    assert "secret-bucket" not in repr(calls[1])
