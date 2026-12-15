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

from typing import TYPE_CHECKING, Any, ClassVar, NoReturn

from airflow.sdk.bases.operator import BaseOperator
from airflow.sdk.exceptions import AirflowFailException

if TYPE_CHECKING:
    from airflow.sdk.definitions.context import Context


class LangSdkProviderOperator(BaseOperator):
    """
    Base class of an operator that a Lang SDK implements, so that a Python Dag can use it.

    A generated provider package subclasses it once for each operator. The subclass takes the operator's
    arguments, keeps each as an attribute of the same name, and lists their names in ``operator_params``.
    It has no code to run. Set the ``queue`` of the task to one that ``[sdk] queue_to_coordinator`` routes
    to the coordinator of the SDK that implements the operator, and that SDK runs the task.

    An argument that is a template field can take the result of another task, as the whole argument. An
    argument left at its default is not sent, so the SDK applies its own default.

    :cvar operator_params: The names of the operator's own arguments, in the order of its constructor.
    """

    is_stub = True
    operator_params: ClassVar[tuple[str, ...]] = ()

    @classmethod
    def get_serialized_fields(cls):
        fields = super().get_serialized_fields()
        return fields | {"_is_sensor"} if cls._is_sensor else fields

    @classmethod
    def partial(cls, *args: Any, **kwargs: Any) -> NoReturn:
        raise TypeError(f"{cls.__name__} is implemented in a Lang SDK and cannot be mapped")

    def execute(self, context: Context):
        raise AirflowFailException(
            f"{type(self).__name__} is implemented in a Lang SDK. Set its queue to one that "
            "[sdk] queue_to_coordinator routes to the coordinator of that SDK."
        )
