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

// Dag and task params: what an author declares, and the check that a declaration is one Airflow can
// carry. The worker applies the Dag run's `conf` and validates the schema before the task starts,
// so nothing here interprets JSON Schema.

import type { JsonValue } from "./client-types.js";
import { isPlainRecord } from "./dag.js";
import { toPlainJson } from "./plain-json.js";

/**
 * One Dag or task param, as Python's `Param` holds it.
 *
 * A param has either a `value`, where `null` is a default like any other, or `required: true`,
 * which means the Dag run's `conf` has to supply it.
 *
 * ```ts
 * const params: Params = {
 *   region: { value: "us", schema: { enum: ["us", "eu"] } },
 *   owner: { required: true, schema: { type: "string" } },
 * };
 * ```
 */
export type Param = {
  /** Shown beside the param in the trigger form. */
  readonly description?: string;
  /** JSON Schema keys, such as `type`, `enum` and `minimum`. */
  readonly schema?: Readonly<Record<string, JsonValue>>;
} & (
  | {
      /** Default value. `null` is a default like any other. */
      readonly value: JsonValue;
      readonly required?: never;
    }
  | {
      /** No default: the Dag run's `conf` has to supply the value. */
      readonly required: true;
      readonly value?: never;
    }
);

/** Params by name. */
export type Params = Readonly<Record<string, Param>>;

const PARAM_KEYS: ReadonlySet<string> = new Set(["value", "required", "description", "schema"]);

/**
 * Internal: check the `params` option of a Dag or a task. `owner` names it in an error.
 *
 * TypeScript is bypassable, so a param with both or neither of `value` and `required`, or a value
 * that JSON cannot carry, is rejected here rather than reaching the serializer.
 */
export function checkParams(owner: string, params: unknown): void {
  if (params === undefined) return;
  if (!isPlainRecord(params)) {
    throw new Error(`params of ${owner} must be an object of params by name`);
  }
  for (const [name, param] of Object.entries(params)) {
    if (name === "") throw new Error(`params of ${owner} has a param with an empty name`);
    checkParam(`param "${name}" of ${owner}`, param);
  }
}

function checkParam(label: string, param: unknown): void {
  if (!isPlainRecord(param)) {
    throw new Error(`${label} must be an object of { value, ... } or { required: true, ... }`);
  }
  for (const key of Object.keys(param)) {
    if (!PARAM_KEYS.has(key)) throw new Error(`${label} has an unknown key "${key}"`);
  }
  const { value, required, description, schema } = param;
  if (required !== undefined && required !== true) {
    throw new Error(
      `${label} key "required" must be true; give a "value" for a param with a default`,
    );
  }
  if (required === true && value !== undefined) {
    throw new Error(`${label} needs a value or required: true, not both`);
  }
  if (required === undefined && value === undefined) {
    throw new Error(`${label} needs a value or required: true`);
  }
  if (value !== undefined) toPlainJson(value, `${label} key "value"`);
  if (description !== undefined && typeof description !== "string") {
    throw new Error(`${label} key "description" must be a string`);
  }
  if (schema !== undefined) {
    if (!isPlainRecord(schema)) {
      throw new Error(`${label} key "schema" must be a JSON Schema object`);
    }
    toPlainJson(schema, `${label} key "schema"`);
  }
}
