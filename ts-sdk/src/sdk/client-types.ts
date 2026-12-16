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

import type { EnvelopeEncodable } from "./plain-json.js";

/** JSON-compatible value accepted by Airflow for XCom payloads. */
export type JsonValue =
  string | number | boolean | null | JsonValue[] | { [key: string]: JsonValue };

/** A JSON object, such as the `extra` of an asset. */
export type JsonObject = { [key: string]: JsonValue };

/**
 * The part of `T` that JSON can carry, matched structurally.
 *
 * `Extract<T, JsonValue>` would do for a type literal but collapses an
 * `interface` to `never`, since an interface gets no implicit index signature
 * and so never matches `JsonValue`'s object arm. An object survives only if
 * every property does, which leaves types JSON cannot carry — a `Date`, a
 * method — as `never`.
 *
 * A class that encodes itself as a serde envelope, such as `ObjectStoragePath`, is the exception.
 */
export type JsonCompatible<T> = T extends JsonValue
  ? T
  : // A class that writes itself as a serde envelope, such as `ObjectStoragePath`, is carried too.
    T extends EnvelopeEncodable
    ? T
    : // A function is an object with no keys, so it would otherwise map to `{}`
      // and take every method of a class along with it.
      T extends (...args: never[]) => unknown
      ? never
      : T extends readonly (infer TElement)[]
        ? readonly JsonCompatible<TElement>[]
        : T extends object
          ? T extends { [K in keyof T]: JsonCompatible<T[K]> }
            ? { [K in keyof T]: JsonCompatible<T[K]> }
            : never
          : never;

/**
 * Options for pulling an XCom value.
 *
 * `dagId` and `runId` default to the running task's context when omitted or
 * `null`. Pass them only when pulling an XCom value from another Dag or run.
 */
export interface GetXComOpts {
  /** XCom key to read; defaults to `"return_value"`. */
  key?: string;
  dagId?: string | null;
  runId?: string | null;
  /** Task that pushed the XCom value. */
  taskId: string;
  /**
   * Map index of the task instance to read, or `null` (the default) to read
   * the task's result.
   *
   * With `null`, what is read depends on whether the task is mapped, as its
   * definition in the Dag says, not on how many instances it ran:
   *
   * - For a task that is not mapped, its value.
   * - For a mapped task, the values of all its instances as an array ordered
   *   by map index. Instances that pushed nothing are left out. If none
   *   pushed a value, including when the task expanded to no instances, the
   *   result is `null`.
   *
   * A map index reads that one instance's value. One that selects no task
   * instance of the task, such as any map index of a task that is not
   * mapped, reads `null`.
   */
  mapIndex?: number | null;
  includePriorDates?: boolean;
}

/**
 * Options for pushing an XCom value.
 *
 * `dagId`, `taskId`, and `runId` default to the running task's context when
 * omitted or `null`.
 *
 * `mapIndex` defaults to the running task's own map index when the target is
 * the running task, and to the unmapped value for any other task or run. Pass
 * a number to pick one mapped instance, or `null` for the unmapped one.
 */
export interface SetXComOpts<T = JsonValue> {
  /** XCom key to write; defaults to `"return_value"`. */
  key?: string;
  value: JsonValue | JsonCompatible<T>;
  dagId?: string | null;
  runId?: string | null;
  taskId?: string | null;
  mapIndex?: number | null;
}

/**
 * Pass as {@link TaskStateStoreSetOpts.retention} to store a task state
 * store key with no expiry, regardless of the deployment default.
 *
 * A symbol rather than a number, so a retention that reaches `Infinity` by
 * accident (a division by zero, for example) is rejected instead of silently
 * storing a key forever.
 */
export const NEVER_EXPIRE: unique symbol = Symbol("@apache-airflow/ts-sdk/NEVER_EXPIRE");

/** Options for a task state store write. */
export interface TaskStateStoreSetOpts {
  /**
   * How long to keep the key, in seconds, counted from the write; `0` expires
   * it immediately.
   *
   * Omitting it follows the deployment's `[state_store] default_retention_days`,
   * which the coordinator passes to the runtime. Pass {@link NEVER_EXPIRE} to
   * store the key with no expiry regardless of that default.
   */
  retention?: number | typeof NEVER_EXPIRE;
}

/**
 * A Dag run that finished successfully before the running task's Dag run, as
 * {@link TaskClient.getPreviousSuccessfulDagRun} returns it.
 *
 * Each field is `null` when the run has no such value, for example a data interval on a run
 * that was triggered without one.
 */
export interface PreviousSuccessfulDagRun {
  /** Start of the run's data interval. */
  readonly dataIntervalStart: Date | null;
  /** End of the run's data interval. */
  readonly dataIntervalEnd: Date | null;
  /** When the run started. */
  readonly startDate: Date | null;
  /** When the run finished. */
  readonly endDate: Date | null;
}

/**
 * What {@link TaskClient.inletEvents} filters an inlet's events by. Every field is optional, and
 * an event has to match all that are set.
 */
export interface InletEventQueryParams {
  /** Only events at or after this time: a `Date` or an ISO 8601 string with an offset. */
  after?: Date | string;
  /** Only events at or before this time: a `Date` or an ISO 8601 string with an offset. */
  before?: Date | string;
  /** Oldest first when `true`, newest first when `false`. Default: `true`. */
  ascending?: boolean;
  /** The most events to return, a whole number of at least 1. Default: all of them. */
  limit?: number;
  /** Only events with exactly this partition key. */
  partitionKey?: string;
  /**
   * Only events whose partition key matches this regular expression. Airflow refuses the query
   * unless `[api] regexp_query_timeout` is set to a positive number of seconds.
   */
  partitionKeyPattern?: string;
  /**
   * Only events whose `extra` holds every one of these keys with exactly this string. Airflow
   * compares JSON values, so an event whose value is a number or another non-string never matches.
   */
  extra?: Readonly<Record<string, string>>;
}

/** What {@link InletEventAccessor.first} and {@link InletEventAccessor.last} filter by. */
export type InletEventFilter = Omit<InletEventQueryParams, "ascending" | "limit">;

/**
 * The events of one inlet of the running task. Get it from {@link TaskClient.inletEvents}.
 *
 * ```ts
 * const events = getClient().inletEvents(orders);
 * const recent = await events.query({ ascending: false, limit: 5 });
 * const oldest = await events.first({ partitionKey: "2026-12-01" });
 * ```
 */
export interface InletEventAccessor {
  /**
   * The events that match `params`, oldest first unless `ascending` is `false`. Airflow runs the
   * query each time it is called.
   *
   * @throws `TypeError` or `RangeError` when `params` holds a value of the wrong kind.
   */
  query(params?: InletEventQueryParams): Promise<AssetEvent[]>;
  /** The oldest event that matches `filter`, or `null` when none does. */
  first(filter?: InletEventFilter): Promise<AssetEvent | null>;
  /** The newest event that matches `filter`, or `null` when none does. */
  last(filter?: InletEventFilter): Promise<AssetEvent | null>;
}

/** An asset event that {@link InletEventAccessor} returns. */
export interface AssetEvent {
  readonly id: number;
  /** When Airflow recorded the event. */
  readonly timestamp: Date;
  /** The `extra` of the event, or `null` when it has none. */
  readonly extra: JsonObject | null;
  /** The asset the event is for. */
  readonly asset: {
    readonly name: string;
    readonly uri: string;
    readonly group: string;
    readonly extra: JsonObject | null;
  };
  /** The Dag, task, Dag run and map index of the task instance that emitted the event, when one did. */
  readonly sourceDagId: string | null;
  readonly sourceTaskId: string | null;
  readonly sourceRunId: string | null;
  readonly sourceMapIndex: number | null;
  /** The partition key of the event, or `null` when it has none. */
  readonly partitionKey: string | null;
}

/**
 * An asset event that caused the running Dag run, as {@link TaskContext.triggeringAssetEvents}
 * returns it. It has no `id` and no asset `group`, and names the aliases it came through.
 */
export interface TriggeringAssetEvent {
  /** When Airflow recorded the event. */
  readonly timestamp: Date;
  /** The `extra` of the event. */
  readonly extra: JsonObject;
  /** The asset the event is for. */
  readonly asset: {
    readonly name: string;
    readonly uri: string;
    readonly extra: JsonObject;
  };
  /** The Dag, task, Dag run and map index of the task instance that emitted the event, when one did. */
  readonly sourceDagId: string | null;
  readonly sourceTaskId: string | null;
  readonly sourceRunId: string | null;
  readonly sourceMapIndex: number | null;
  /** The names of the aliases the event was emitted through. */
  readonly sourceAliases: readonly string[];
  /** The partition key of the event, or `null` when it has none. */
  readonly partitionKey: string | null;
}

/** Airflow Connection details returned by a task client. */
export interface ConnectionResult {
  id: string;
  type: string;
  host?: string | null;
  schema?: string | null;
  login?: string | null;
  password?: string | null;
  port?: number | null;
  extra?: string | null;
}
