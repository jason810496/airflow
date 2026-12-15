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
"""Node.js runtime coordinator that launches a Node.js subprocess for task execution and Dag parsing."""

from __future__ import annotations

import os
import pathlib
from typing import TYPE_CHECKING

import attrs
import structlog

from airflow.sdk.coordinators._bundle_metadata import ResolvedBundle, walk_files
from airflow.sdk.coordinators._subprocess import SubprocessCoordinator
from airflow.sdk.coordinators.node._bundle_reader import BUNDLE_SUFFIX, read_bundle
from airflow.sdk.coordinators.node._provider_runner import find_provider_runner, read_runner_schema_version

if TYPE_CHECKING:
    from collections.abc import Sequence
    from typing import Self

    from structlog.typing import FilteringBoundLogger

    from airflow.sdk.api.datamodels._generated import TaskInstance

log: FilteringBoundLogger = structlog.get_logger(logger_name="coordinators.node")


def _is_bundle(path: pathlib.Path) -> bool:
    return path.name.endswith(BUNDLE_SUFFIX)


class _NoDeclaringBundleError(FileNotFoundError):
    """No bundle declares the Dag or task, and every candidate was read and verified."""


@attrs.define
class _Bundle(ResolvedBundle):
    @classmethod
    def find(cls, roots: Sequence[pathlib.Path], dag_id: str, task_id: str | None = None) -> Self:
        """
        Return the first verified configured bundle that declares *dag_id*.

        With *task_id*, the bundle must also register a handler for that task. Raises
        :class:`_NoDeclaringBundleError` when no bundle declares it, and a plain ``FileNotFoundError``
        when a candidate could not be read or failed verification, since that candidate may be the one
        that declares it.
        """
        log.debug("Finding TypeScript bundles recursively", roots=roots, dag_id=dag_id, task_id=task_id)
        subject = f"dag_id={dag_id!r}" if task_id is None else f"dag_id={dag_id!r} and task_id={task_id!r}"
        rejected: list[tuple[pathlib.Path, str]] = []
        unusable = False
        for candidate in walk_files(roots, match=_is_bundle):
            try:
                metadata = read_bundle(candidate)
                if dag_id not in metadata.dag_ids:
                    log.debug(
                        "TypeScript bundle does not contain requested Dag; skipping",
                        path=candidate,
                        dag_id=dag_id,
                    )
                    rejected.append(
                        (candidate, f"verified bundle declares dag_ids={sorted(metadata.dag_ids)!r}")
                    )
                    continue
                if task_id is not None and task_id not in metadata.tasks[dag_id]:
                    log.debug(
                        "TypeScript bundle does not declare requested task; skipping",
                        path=candidate,
                        dag_id=dag_id,
                        task_id=task_id,
                    )
                    rejected.append(
                        (candidate, f"verified bundle declares tasks={sorted(metadata.tasks[dag_id])!r}")
                    )
                    continue
                bundle = cls(path=candidate, schema_version=metadata.supervisor_schema_version)
            except (OSError, TypeError, ValueError) as exc:
                log.debug(
                    "TypeScript bundle rejected; skipping",
                    path=candidate,
                    reason=str(exc),
                    exc_info=True,
                )
                rejected.append((candidate, str(exc)))
                unusable = True
                continue
            log.debug("Selected TypeScript bundle", path=candidate, dag_id=dag_id, task_id=task_id)
            return bundle

        searched = os.pathsep.join(os.fspath(root) for root in roots)
        error_type = FileNotFoundError if unusable else _NoDeclaringBundleError
        if rejected:
            details = "; ".join(f"{path}: {reason}" for path, reason in rejected)
            raise error_type(
                f"Cannot find usable TypeScript bundle containing {subject} in {searched}: "
                f"rejected candidates ({details})"
            )
        raise error_type(f"Cannot find TypeScript bundle containing {subject} in {searched}")


@attrs.define(kw_only=True)
class NodeCoordinator(SubprocessCoordinator):
    """
    Coordinator that launches a Node.js subprocess for task execution and Dag parsing.

    Configuration is taken from the ``[sdk] coordinators`` entry that constructs
    this instance::

        {
            "ts": {
                "classpath": "airflow.sdk.coordinators.node.NodeCoordinator",
                "kwargs": {
                    "node_executable": "node",
                    "task_handler_bundle_name": "ts-task-handlers",
                },
            }
        }

    :param node_executable: Path to the ``node`` binary (defaults to
        ``"node"``, which relies on ``$PATH``).
    :param task_handler_bundle_name: Name of the Dag bundle searched recursively for the first
        verified ``*.min.mjs`` bundle declaring the task instance's Dag. It must be registered in
        ``[dag_processor] dag_bundle_config_list``. If unset, the task's own Dag bundle is used.
    :param task_startup_timeout: Maximum time the coordinator waits for a task
        process to start, in seconds. The default is 10 seconds.
    :param node_modules_path: A ``node_modules`` directory with ``@apache-airflow/ts-sdk`` and the
        TypeScript providers installed. If set, a task that no bundle declares runs in the SDK's
        ``airflow-ts-provider-runner``, which loads the provider operator the task names. If unset, such
        a task fails when no bundle declares its Dag.

    A task of a native TypeScript Dag runs the ``*.min.mjs`` bundle its Dag was parsed from.
    Any other task runs the first bundle that declares its Dag. With ``node_modules_path`` set,
    the bundle must declare the task itself. A bundle that cannot be read or fails its integrity check
    fails the task instead of starting the runner.

    The coordinator also parses native TypeScript Dags: every packed ``*.min.mjs`` bundle in a
    Dag bundle is run to list its Dags. With one NodeCoordinator configured, it parses the bundles
    of every Dag bundle. With several, ``[sdk] dag_bundle_to_coordinator`` picks the one that
    parses a Dag bundle.
    """

    node_executable: str = "node"
    node_modules_path: str | None = None

    def _build_execute_task_command(self, *, what: TaskInstance) -> tuple[list[str], str | None]:
        roots = self._get_scan_roots()
        if self.node_modules_path is None:
            try:
                bundle = _Bundle.find(roots, what.dag_id)
            except _NoDeclaringBundleError as e:
                raise _NoDeclaringBundleError(
                    f"{e}. If the task of a Python Dag uses a TypeScript provider, "
                    "set node_modules_path in the [sdk] coordinators kwargs."
                ) from e
            return [self.node_executable, os.fspath(bundle.path)], bundle.schema_version
        try:
            bundle = _Bundle.find(roots, what.dag_id, what.task_id)
        except _NoDeclaringBundleError as e:
            log.info(
                "No TypeScript bundle declares the task; starting the provider runner",
                dag_id=what.dag_id,
                task_id=what.task_id,
                reason=str(e),
            )
            return self._build_provider_runner_command(self.node_modules_path)
        return [self.node_executable, os.fspath(bundle.path)], bundle.schema_version

    def _build_provider_runner_command(self, node_modules_path: str) -> tuple[list[str], str]:
        runner = find_provider_runner(node_modules_path)
        schema_version = read_runner_schema_version(
            self.node_executable, runner, timeout=self.task_startup_timeout
        )
        return [self.node_executable, os.fspath(runner), "--node-modules", node_modules_path], schema_version

    def _build_bundle_command(self, path: pathlib.Path) -> tuple[list[str], str]:
        """Return the command that runs the packed bundle at *path*, and its supervisor schema version."""
        return [self.node_executable, os.fspath(path)], read_bundle(path).supervisor_schema_version

    def _build_dag_file_command(
        self, *, what: TaskInstance, path: pathlib.Path
    ) -> tuple[list[str], str | None]:
        return self._build_bundle_command(path)

    def _build_parse_dag_command(self, *, path: pathlib.Path) -> tuple[list[str], str | None]:
        return self._build_bundle_command(path)
