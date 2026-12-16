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

import { brand, DUPLICATE_COPY_HINT, hasBrand } from "./brand.js";
import type { JsonValue } from "./client-types.js";
import { deepFreezeJson } from "./frozen-json.js";
import { describeType } from "./plain-json.js";

/**
 * What a bundle writes for a partition mapper, a window or a wait policy: the import path of the
 * Python class and the keyword arguments of its constructor. Airflow builds the object from it
 * when it parses the Dag.
 */
export type PartitionMapperParseForm = {
  readonly __type: string;
  readonly __kwargs: { readonly [name: string]: JsonValue };
};

let mapperFormOf: (mapper: PartitionMapper) => PartitionMapperParseForm;
let windowFormOf: (window: Window) => PartitionMapperParseForm;
let waitPolicyFormOf: (policy: WaitPolicy) => PartitionMapperParseForm;

/**
 * Maps the partition key of an upstream asset event to the keys of a downstream Dag run. It is
 * opaque: pass it where a schedule takes a partition mapper.
 */
export class PartitionMapper {
  readonly #parseForm: PartitionMapperParseForm;

  static {
    mapperFormOf = (mapper) => mapper.#parseForm;
  }

  /** @internal Built by the mapper builders of this SDK, never by an author. */
  constructor(parseForm: PartitionMapperParseForm) {
    brand(this, "PartitionMapper");
    this.#parseForm = deepFreezeJson(parseForm);
  }
}

/**
 * The set of upstream keys that make up one downstream key of a `rollup`, or the downstream keys
 * of a `fanOut`. It is opaque: pass it as the `window` of one of them.
 */
export class Window {
  readonly #parseForm: PartitionMapperParseForm;

  static {
    windowFormOf = (window) => window.#parseForm;
  }

  /** @internal Built by the window builders of this SDK, never by an author. */
  constructor(parseForm: PartitionMapperParseForm) {
    brand(this, "Window");
    this.#parseForm = deepFreezeJson(parseForm);
  }
}

/**
 * Decides when a `rollup` fires given the upstream keys that have arrived. It is opaque: pass it
 * as the `waitPolicy` of a `rollup`.
 */
export class WaitPolicy {
  readonly #parseForm: PartitionMapperParseForm;

  static {
    waitPolicyFormOf = (policy) => policy.#parseForm;
  }

  /** @internal Built by `waitForAll()` and `minimumCount()`, never by an author. */
  constructor(parseForm: PartitionMapperParseForm) {
    brand(this, "WaitPolicy");
    this.#parseForm = deepFreezeJson(parseForm);
  }
}

/** Internal: the import path of the rollup mapper, which needs the events of every key batched. */
export const ROLLUP_MAPPER = "airflow.partition_mappers.base.RollupMapper";

/** Internal: whether `mapper` is a rollup, as Python's `is_rollup` says. */
export function isRollup(mapper: PartitionMapperParseForm): boolean {
  return mapper.__type === ROLLUP_MAPPER;
}

/** Internal: whether `value` carries the PartitionMapper brand, from any copy of this package. */
export function hasPartitionMapperBrand(value: unknown): boolean {
  return hasBrand(value, "PartitionMapper");
}

/** Internal: the form `mapper` takes in the Dag JSON. */
export function partitionMapperParseForm(mapper: PartitionMapper): PartitionMapperParseForm {
  return mapperFormOf(mapper);
}

/** Internal: the form of `value`, a partition mapper. `label` names `value` in an error. */
export function readPartitionMapper(value: unknown, label: string): PartitionMapperParseForm {
  if (value instanceof PartitionMapper) return mapperFormOf(value);
  throw notOurs(value, label, "PartitionMapper", "a partition mapper from the mappers module");
}

/** Internal: the form of `value`, a window. `label` names `value` in an error. */
export function readWindow(value: unknown, label: string): PartitionMapperParseForm {
  if (value instanceof Window) return windowFormOf(value);
  throw notOurs(value, label, "Window", "a window such as dayWindow()");
}

/** Internal: the form of `value`, a wait policy. `label` names `value` in an error. */
export function readWaitPolicy(value: unknown, label: string): PartitionMapperParseForm {
  if (value instanceof WaitPolicy) return waitPolicyFormOf(value);
  throw notOurs(value, label, "WaitPolicy", "waitForAll() or minimumCount()");
}

function notOurs(value: unknown, label: string, brandName: string, expected: string): Error {
  if (hasBrand(value, brandName)) return new Error(`${label} ${DUPLICATE_COPY_HINT}`);
  return new Error(`${label} must be ${expected}, not ${describeType(value)}`);
}
