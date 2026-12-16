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

// Packs the feature bundles: every `src/features/<name>.ts` becomes `dist/<name>.min.mjs`.
//
//   node scripts/build-features.mjs            pack every feature
//   node scripts/build-features.mjs <name>...  pack only the named features
//
// A file is an entrypoint that registers its Dags and ends with `await bundle.serve()`. Prefix a
// scratch file with `_` to keep it out of the build.

import console from "node:console";
import { execFileSync } from "node:child_process";
import { existsSync, readdirSync } from "node:fs";
import path from "node:path";
import process from "node:process";
import { fileURLToPath, pathToFileURL } from "node:url";

export const FEATURES_DIR = "src/features";
export const OUTPUT_DIR = "dist";

/** Names of the feature entrypoints in `featuresDir`, sorted. A missing directory has none. */
export function listFeatures(featuresDir) {
  if (!existsSync(featuresDir)) return [];
  return readdirSync(featuresDir, { withFileTypes: true })
    .filter((entry) => entry.isFile() && /^[^_.].*(?<!\.d)\.ts$/.test(entry.name))
    .map((entry) => entry.name.slice(0, -".ts".length))
    .sort();
}

/** The `airflow-ts-pack` arguments that pack one feature, relative to the example directory. */
export function packArgs(name) {
  return [`${FEATURES_DIR}/${name}.ts`, "--outfile", `${OUTPUT_DIR}/${name}.min.mjs`];
}

/** The features to pack: the requested ones, or every feature when none is requested. */
export function selectFeatures(available, requested) {
  if (requested.length === 0) return available;
  const unknown = requested.filter((name) => !available.includes(name));
  if (unknown.length > 0) {
    throw new Error(
      `Unknown feature ${unknown.join(", ")}; ${FEATURES_DIR} has: ${available.join(", ") || "none"}`,
    );
  }
  return requested;
}

export function buildFeatures(exampleDir, requested = []) {
  const features = selectFeatures(listFeatures(path.join(exampleDir, FEATURES_DIR)), requested);
  const pack = path.join(exampleDir, "node_modules", ".bin", "airflow-ts-pack");
  for (const name of features) {
    console.log(`Packing ${name}`);
    try {
      execFileSync(pack, packArgs(name), { cwd: exampleDir, stdio: "inherit" });
    } catch (error) {
      throw new Error(`Packing ${name} failed`, { cause: error });
    }
  }
  console.log(`Packed ${features.length} feature bundle(s) into ${OUTPUT_DIR}/`);
  return features;
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    buildFeatures(
      path.join(path.dirname(fileURLToPath(import.meta.url)), ".."),
      process.argv.slice(2),
    );
  } catch (error) {
    console.error(error instanceof Error ? error.message : error);
    process.exitCode = 1;
  }
}
