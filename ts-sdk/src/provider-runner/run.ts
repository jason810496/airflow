/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// The provider runner: a coordinator runtime with an empty bundle and the providers of one or more
// `node_modules` directories. It runs a task by the class path in the task's run context, so the
// coordinator starts it as
//
//     node airflow-ts-provider-runner --node-modules <dir> --comm=host:port --logs=host:port
//
// `--airflow-metadata` prints the manifest of an empty bundle and loads no provider.

import { AIRFLOW_METADATA_FLAG } from "../coordinator/manifest.js";
import { startCoordinator } from "../coordinator/runtime.js";
import { loadProviderRegistry } from "../provider/registry.js";
import { Bundle } from "../sdk/bundle.js";

const NODE_MODULES_FLAG = "--node-modules";

/** Every directory named by `--node-modules <dir>` or `--node-modules=<dir>`, in order. */
export function parseNodeModules(argv: readonly string[]): string[] {
  const directories: string[] = [];
  for (const [index, arg] of argv.entries()) {
    if (arg.startsWith(`${NODE_MODULES_FLAG}=`)) {
      directories.push(arg.slice(NODE_MODULES_FLAG.length + 1));
    } else if (arg === NODE_MODULES_FLAG) {
      const directory = argv[index + 1];
      if (directory === undefined || directory.startsWith("--")) {
        throw new Error(`${NODE_MODULES_FLAG} needs a directory`);
      }
      directories.push(directory);
    }
  }
  return directories;
}

/** Run one task, or print the manifest, as `argv` says. Resolves when the task has been reported. */
export async function runProviderRunner(argv: readonly string[]): Promise<void> {
  if (argv.includes(AIRFLOW_METADATA_FLAG)) {
    await startCoordinator(new Bundle(), { argv });
    return;
  }
  const nodeModules = parseNodeModules(argv);
  if (nodeModules.length === 0) {
    throw new Error(
      `airflow-ts-provider-runner needs ${NODE_MODULES_FLAG} <dir>, the node_modules directory ` +
        "of the providers to load",
    );
  }
  const providerRegistry = await loadProviderRegistry(nodeModules);
  await startCoordinator(new Bundle(), { argv, providerRegistry });
}
