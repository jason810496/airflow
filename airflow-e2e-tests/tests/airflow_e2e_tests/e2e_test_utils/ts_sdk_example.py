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
"""Lay out the built TypeScript SDK example for a stack: bundles, Python Dags and plugins.

Every bundle in ``ts-sdk/example/dist`` goes to two places. ``ts-bundles`` is the ``ts-task-handlers`` Dag
bundle, where the NodeCoordinator finds the handlers of a Python Dag with a stub TaskHandler.
``dags/typescript`` is in the Dags folder, where the Dag processor parses each bundle's own Dags.
``ts-bundles`` carries an ignore file, so the Dag processor parses each Dag once. A feature adds its bundle,
Python Dag or plugin to the example and the stack picks it up, with no list to edit here.
"""

from __future__ import annotations

import shutil
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

# What ``pnpm run build`` names the main bundle. It is renamed on the way in: the coordinator routes on the
# metadata embedded in a bundle, not on its file name.
MAIN_BUNDLE = "bundle.min.mjs"
MAIN_BUNDLE_AS = "example.min.mjs"

HANDLERS_DIR = "ts-bundles"
NATIVE_DAGS_DIR = "typescript"
BUNDLE_SUFFIX = ".min.mjs"


def list_bundles(dist: Path) -> list[Path]:
    """Return the packed bundles in *dist*, sorted by name."""
    return sorted(dist.glob(f"*{BUNDLE_SUFFIX}"))


def stage_example_files(example_path: Path, tmp_dir: Path) -> list[str]:
    """
    Copy the example's bundles, Python Dags and plugins into the stack directory *tmp_dir*.

    :param example_path: ``ts-sdk/example``, with its bundles built into ``dist``.
    :param tmp_dir: The stack directory that holds ``dags``, ``plugins`` and the compose files.
    :return: The names of the staged bundles, as they appear in ``ts-bundles``.
    :raises FileNotFoundError: When ``dist`` holds no main bundle, so the build did not run.
    """
    dist = example_path / "dist"
    bundles = list_bundles(dist)
    if not (dist / MAIN_BUNDLE).is_file():
        raise FileNotFoundError(f"{dist / MAIN_BUNDLE} is missing: build the example before staging it")

    handlers_dir = tmp_dir / HANDLERS_DIR
    native_dags_dir = tmp_dir / "dags" / NATIVE_DAGS_DIR
    handlers_dir.mkdir(parents=True, exist_ok=True)
    native_dags_dir.mkdir(parents=True, exist_ok=True)
    (handlers_dir / ".airflowignore").write_text(f"*{BUNDLE_SUFFIX}\n")

    staged = []
    for bundle in bundles:
        name = MAIN_BUNDLE_AS if bundle.name == MAIN_BUNDLE else bundle.name
        shutil.copyfile(bundle, handlers_dir / name)
        shutil.copyfile(bundle, native_dags_dir / name)
        staged.append(name)

    dags_dir = tmp_dir / "dags"
    for dag_file in sorted((example_path / "dags").glob("*.py")):
        shutil.copyfile(dag_file, dags_dir / dag_file.name)

    plugins_dir = tmp_dir / "plugins"
    plugins_dir.mkdir(exist_ok=True)
    plugin_sources = (example_path / "plugins").glob("*")
    for plugin in sorted(plugin_sources):
        if plugin.name == "__pycache__":
            continue
        if plugin.is_dir():
            shutil.copytree(
                plugin,
                plugins_dir / plugin.name,
                ignore=shutil.ignore_patterns("__pycache__"),
                dirs_exist_ok=True,
            )
        else:
            shutil.copyfile(plugin, plugins_dir / plugin.name)
    return staged
