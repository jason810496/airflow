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

// The events of an inlet, read through `getClient().inletEvents()`. The runtime sends each query to
// the supervisor, which asks the Execution API, so a query sees events recorded since the task began.

import type {
  AssetEvent,
  InletEventAccessor,
  InletEventFilter,
  InletEventQueryParams,
} from "./client-types.js";
import { isPlainRecord } from "./dag.js";
import { describeType } from "./plain-json.js";
import { isPythonDatetimeInstant, parseOffsetDateTime } from "./python-kwargs.js";

/** What an accessor reads events of: a concrete asset by its key, or an alias by its name. */
export type InletTarget =
  | { readonly kind: "asset"; readonly name: string; readonly uri: string }
  | { readonly kind: "alias"; readonly name: string };

/** The filters of one query, in the fields of the supervisor's request. */
export interface InletEventRequest {
  after?: string;
  before?: string;
  limit?: number;
  ascending: boolean;
  partition_key?: string;
  partition_key_regexp_pattern?: string;
  extra?: Record<string, string>;
}

/** Sends one query and answers the events of `target` that match it. */
export type InletEventFetch = (
  target: InletTarget,
  request: InletEventRequest,
) => Promise<AssetEvent[]>;

const FILTER_KEYS = ["after", "before", "partitionKey", "partitionKeyPattern", "extra"] as const;
const QUERY_KEYS = [...FILTER_KEYS, "ascending", "limit"] as const;

/** Internal: the accessor the runtime hands out. */
export class InletEventsAccessor implements InletEventAccessor {
  constructor(
    readonly target: InletTarget,
    private readonly fetch: InletEventFetch,
  ) {}

  async query(params: InletEventQueryParams = {}): Promise<AssetEvent[]> {
    return this.fetch(this.target, readQuery(params, "query()", QUERY_KEYS));
  }

  async first(filter: InletEventFilter = {}): Promise<AssetEvent | null> {
    return this.#one(readQuery(filter, "first()", FILTER_KEYS), true);
  }

  async last(filter: InletEventFilter = {}): Promise<AssetEvent | null> {
    return this.#one(readQuery(filter, "last()", FILTER_KEYS), false);
  }

  async #one(request: InletEventRequest, ascending: boolean): Promise<AssetEvent | null> {
    const [event] = await this.fetch(this.target, { ...request, limit: 1, ascending });
    return event ?? null;
  }
}

function readQuery(params: unknown, method: string, allowed: readonly string[]): InletEventRequest {
  if (!isPlainRecord(params)) {
    throw new TypeError(`${method} takes an object of filters, not ${describeType(params)}`);
  }
  for (const key of Object.keys(params)) {
    if (!allowed.includes(key)) {
      throw new TypeError(`${method} has no "${key}" filter; it takes ${allowed.join(", ")}`);
    }
  }
  const { after, before, ascending, limit, partitionKey, partitionKeyPattern, extra } = params;
  const request: InletEventRequest = { ascending: readAscending(ascending, method) };
  if (after !== undefined) request.after = readTime(after, `${method} after`);
  if (before !== undefined) request.before = readTime(before, `${method} before`);
  if (limit !== undefined) request.limit = readLimit(limit, method);
  if (partitionKey !== undefined) {
    request.partition_key = readString(partitionKey, `${method} partitionKey`);
  }
  if (partitionKeyPattern !== undefined) {
    request.partition_key_regexp_pattern = readString(
      partitionKeyPattern,
      `${method} partitionKeyPattern`,
    );
  }
  if (extra !== undefined) {
    const pairs = readExtra(extra, `${method} extra`);
    if (pairs !== undefined) request.extra = pairs;
  }
  return request;
}

function readAscending(value: unknown, method: string): boolean {
  if (value === undefined) return true;
  if (typeof value !== "boolean") {
    throw new TypeError(`${method} ascending must be a boolean, not ${describeType(value)}`);
  }
  return value;
}

function readLimit(value: unknown, method: string): number {
  if (typeof value !== "number") {
    throw new TypeError(`${method} limit must be a number, not ${describeType(value)}`);
  }
  if (!Number.isInteger(value) || value < 1) {
    throw new RangeError(`${method} limit must be a whole number of at least 1, got ${value}`);
  }
  return value;
}

function readString(value: unknown, label: string): string {
  if (typeof value !== "string") {
    throw new TypeError(`${label} must be a string, not ${describeType(value)}`);
  }
  return value;
}

/** A time as the supervisor takes it: an ISO 8601 string with an offset, which a `Date` is written as. */
function readTime(value: unknown, label: string): string {
  if (value instanceof Date) {
    if (!isPythonDatetimeInstant(value.getTime())) {
      throw new RangeError(
        `${label} is a Date Python cannot hold; use one from the year 1 to 9999`,
      );
    }
    return value.toISOString();
  }
  if (typeof value !== "string") {
    throw new TypeError(
      `${label} must be a Date or an ISO 8601 string with an offset, not ${describeType(value)}`,
    );
  }
  if (parseOffsetDateTime(value) === undefined) {
    throw new RangeError(
      `${label} must be an ISO 8601 date and time with an offset, such as ` +
        `"2026-12-31T00:00:00+01:00" or "2026-12-31T00:00:00Z", not ${JSON.stringify(value)}`,
    );
  }
  return value;
}

/** The pairs to match, or `undefined` for none. Airflow splits each at its first `=`, so a key has none. */
function readExtra(value: unknown, label: string): Record<string, string> | undefined {
  if (!isPlainRecord(value)) {
    throw new TypeError(`${label} must be an object of strings, not ${describeType(value)}`);
  }
  const pairs: Record<string, string> = {};
  for (const [key, item] of Object.entries(value)) {
    if (key.includes("=")) {
      throw new RangeError(`${label} has the key ${JSON.stringify(key)}, which holds an "="`);
    }
    pairs[key] = readString(item, `${label} "${key}"`);
  }
  return Object.keys(pairs).length === 0 ? undefined : pairs;
}
