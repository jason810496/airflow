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

// Dag and task fields that the generated authoring tables leave out, because the Dag schema types
// them as an object or as a nullable value: what an author declares, and the check that a
// declaration is one Airflow can carry.

import type { JsonValue } from "./client-types.js";
import { isPlainRecord } from "./dag.js";
import { toPlainJson } from "./plain-json.js";
import type { DagRunType } from "./task.js";

/** Links for the owners of a Dag, by owner name. The Dag list shows an owner as a link. */
export type OwnerLinks = Readonly<Record<string, string>>;

/** The permissions a role has on the Dag, by resource, such as `{ DAGs: ["can_read"] }`. */
export type AccessControl = Readonly<Record<string, Readonly<Record<string, readonly string[]>>>>;

/** Settings of the executor that runs a task, as Python's `executor_config` holds them. */
export type ExecutorConfig = Readonly<Record<string, JsonValue>>;

const RUN_TYPES: Readonly<Record<DagRunType, true>> = {
  backfill: true,
  scheduled: true,
  manual: true,
  operator_triggered: true,
  asset_triggered: true,
  asset_materialization: true,
};

/**
 * Internal: check the hand-written Dag fields of a spec. `owner` names the Dag in an error.
 *
 * TypeScript is bypassable, so a shape the serializer cannot carry is rejected here rather than
 * reaching it.
 */
export function checkDagFields(owner: string, spec: Readonly<Record<string, unknown>>): void {
  checkOwnerLinks(owner, spec["ownerLinks"]);
  checkAccessControl(owner, spec["accessControl"]);
  checkAllowedRunTypes(owner, spec["allowedRunTypes"]);
  const rerun = spec["rerunWithLatestVersion"];
  if (rerun !== undefined && typeof rerun !== "boolean") {
    throw new Error(`rerunWithLatestVersion of ${owner} must be true or false`);
  }
}

/** Internal: check the `executorConfig` of a task. `owner` names the task in an error. */
export function checkExecutorConfig(owner: string, config: unknown): void {
  if (config === undefined) return;
  if (!isPlainRecord(config)) {
    throw new Error(`executorConfig of ${owner} must be an object`);
  }
  toPlainJson(config, `executorConfig of ${owner}`);
}

function checkOwnerLinks(owner: string, links: unknown): void {
  if (links === undefined) return;
  if (!isPlainRecord(links)) {
    throw new Error(`ownerLinks of ${owner} must be an object of links by owner name`);
  }
  for (const [name, link] of Object.entries(links)) {
    if (typeof link !== "string") {
      throw new Error(`ownerLinks of ${owner} must give owner "${name}" a link as a string`);
    }
  }
}

function checkAccessControl(owner: string, control: unknown): void {
  if (control === undefined) return;
  if (!isPlainRecord(control)) {
    throw new Error(`accessControl of ${owner} must be an object of resources by role`);
  }
  for (const [role, resources] of Object.entries(control)) {
    if (!isPlainRecord(resources)) {
      throw new Error(
        `accessControl of ${owner} must give role "${role}" an object of permissions by resource, ` +
          'such as { DAGs: ["can_read"] }',
      );
    }
    for (const [resource, permissions] of Object.entries(resources)) {
      if (!Array.isArray(permissions) || permissions.some((item) => typeof item !== "string")) {
        throw new Error(
          `accessControl of ${owner} must give role "${role}" an array of strings for ` +
            `resource "${resource}"`,
        );
      }
    }
  }
}

function checkAllowedRunTypes(owner: string, types: unknown): void {
  if (types === undefined) return;
  if (!Array.isArray(types)) {
    throw new Error(`allowedRunTypes of ${owner} must be an array of run types`);
  }
  for (const type of types) {
    if (typeof type !== "string" || !Object.hasOwn(RUN_TYPES, type)) {
      throw new Error(
        `allowedRunTypes of ${owner} has ${typeof type === "string" ? JSON.stringify(type) : "a value"}, ` +
          `which is not a run type; use one of ${Object.keys(RUN_TYPES).join(", ")}`,
      );
    }
  }
}
