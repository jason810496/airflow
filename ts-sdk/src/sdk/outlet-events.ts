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

// The asset events a task emits, recorded per outlet through `getContext().outletEvents()`. The
// runtime sends them with the task's success, as Python's `outlet_events` does.

import type { Asset, AssetExtra, AssetRef } from "./assets.js";
import type { JsonObject } from "./client-types.js";
import { describeType, toPlainJson } from "./plain-json.js";
import { isPlainRecord } from "./dag.js";

/**
 * The events a task records for one of its outlets. Get it from `getContext().outletEvents()`.
 *
 * An asset outlet that records nothing still gets one event when the task succeeds. Await every
 * `add()` before the task function returns, since the events are sent as the task ends.
 */
export interface OutletEventAccessor {
  /** Set the `extra` of the event, replacing any set before. It has to be a JSON object. */
  setExtra(extra: AssetExtra): void;
  /**
   * Emit one event for each partition key, instead of one event for the Dag run's partition. A key
   * is a string of 1 to 250 characters that is not blank. Throws on an alias.
   */
  addPartitions(keys: string | readonly string[]): void;
  /**
   * Emit an event for `asset` through an alias outlet, with its own `extra`. Airflow creates the
   * asset when none exists. A reference is looked up first and rejects when it points at nothing.
   * Rejects on an outlet that is not an alias.
   */
  add(asset: Asset | AssetRef, extra?: AssetExtra): Promise<void>;
}

/** The longest partition key, in characters, as Airflow stores it. */
const MAX_PARTITION_KEY_LENGTH = 250;

/** An asset as an event names it: the key Airflow knows it by, and its `extra`. */
export interface ResolvedAsset {
  readonly name: string;
  readonly uri: string;
  readonly extra: JsonObject;
}

/** What an accessor records events for: a concrete asset by its key, or an alias by its name. */
export type OutletTarget =
  | { readonly kind: "asset"; readonly name: string; readonly uri: string }
  | { readonly kind: "alias"; readonly name: string };

/** An event an alias outlet emitted for a concrete asset. */
export interface AliasEvent {
  readonly destination: ResolvedAsset;
  readonly extra: JsonObject;
}

/** Internal: the accessor the runtime hands out, which also holds what it recorded. */
export class OutletEventRecorder implements OutletEventAccessor {
  readonly #partitionKeys = new Set<string>();
  readonly #aliasEvents: AliasEvent[] = [];
  #extra: JsonObject = {};

  constructor(
    readonly target: OutletTarget,
    private readonly resolveDestination: (asset: Asset | AssetRef) => Promise<ResolvedAsset>,
  ) {}

  /** The `extra` set for the event, `{}` when none was. */
  get extra(): JsonObject {
    return this.#extra;
  }

  /** The partition keys added, in the order they were added. */
  get partitionKeys(): readonly string[] {
    return [...this.#partitionKeys];
  }

  /** The alias events that finished, in the order they did. */
  get aliasEvents(): readonly AliasEvent[] {
    return this.#aliasEvents;
  }

  setExtra(extra: AssetExtra): void {
    this.#extra = readExtra(extra, "The extra of an outlet event");
  }

  addPartitions(keys: string | readonly string[]): void {
    if (this.target.kind === "alias") {
      throw new TypeError(
        `addPartitions() is not supported on the alias outlet "${this.target.name}": ` +
          "a partition key belongs to a concrete asset",
      );
    }
    for (const key of readPartitionKeys(keys)) this.#partitionKeys.add(key);
  }

  async add(asset: Asset | AssetRef, extra?: AssetExtra): Promise<void> {
    if (this.target.kind !== "alias") {
      throw new TypeError(
        `add() is only for an alias outlet, but this outlet is the asset "${this.target.name}"`,
      );
    }
    const eventExtra =
      extra === undefined ? {} : readExtra(extra, "The extra of an alias outlet event");
    const destination = await this.resolveDestination(asset);
    this.#aliasEvents.push({ destination, extra: eventExtra });
  }
}

function readExtra(extra: unknown, label: string): JsonObject {
  if (!isPlainRecord(extra)) {
    throw new TypeError(`${label} must be an object, not ${describeType(extra)}`);
  }
  return toPlainJson(extra, label) as JsonObject;
}

function readPartitionKeys(keys: unknown): readonly string[] {
  const list: unknown = typeof keys === "string" ? [keys] : keys;
  if (!Array.isArray(list)) {
    throw new TypeError(
      `addPartitions() takes a string or an array of strings, not ${describeType(keys)}`,
    );
  }
  for (const key of list as unknown[]) {
    if (typeof key !== "string") {
      throw new TypeError(`A partition key must be a string, not ${describeType(key)}`);
    }
    if (key.trim() === "") {
      throw new RangeError(
        `A partition key must not be empty or only whitespace, got ${JSON.stringify(key)}`,
      );
    }
    const length = [...key].length;
    if (length > MAX_PARTITION_KEY_LENGTH) {
      throw new RangeError(
        `A partition key must be at most ${MAX_PARTITION_KEY_LENGTH} characters, got ${length}`,
      );
    }
  }
  return list as readonly string[];
}
