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

// Deadline alerts of a Dag. An alert calls its callback when the time a reference names, plus the
// interval, has passed and the Dag run is still running. The builders here make the references
// Airflow ships. A reference that a plugin registers comes from `deadlineReferenceRef()` in the
// `python` module.

import { checkOptions } from "./assets.js";
import type { CallbackFn } from "./callbacks.js";
import type { PythonAsyncCallbackRef, PythonCallbackRef } from "./callback-refs.js";
import { DeadlineReference } from "./deadline-reference.js";
import { describeType } from "./plain-json.js";
import { isPythonDatetimeInstant, parseOffsetDateTime } from "./python-kwargs.js";

export type { DeadlineReference } from "./deadline-reference.js";

/**
 * A deadline alert of a Dag, for the `deadline` of a {@link DagSpec}.
 *
 * ```ts
 * { name: "sla", reference: deadlines.dagRunQueuedAt(), interval: 3600, callback: escalate }
 * ```
 */
export interface DeadlineAlert {
  /** A name for the alert. Optional. */
  readonly name?: string;
  /** The time the interval counts from. */
  readonly reference: DeadlineReference;
  /** How long after the reference the alert fires, in seconds. */
  readonly interval: number;
  /**
   * What to run. A function runs in the runtime and must be named, since the runtime finds it by its
   * name: `function escalate(ctx) {...}`, not an arrow function in this field. A `callbackRef()` runs
   * in Python on a worker, and an `asyncCallbackRef()` in the triggerer.
   */
  readonly callback: CallbackFn | PythonCallbackRef | PythonAsyncCallbackRef;
  /**
   * The queue a function callback runs on, which must map to a coordinator. Default: the Dag's
   * `callbackQueue`, else its `queue`. Only a function callback takes it.
   */
  readonly queue?: string;
  /** The executor a function callback runs on. It needs a `queue`. Only a function callback takes it. */
  readonly executor?: string;
}

/** The logical date of the Dag run. */
export function dagRunLogicalDate(): DeadlineReference {
  return new DeadlineReference({ kind: "dag_run_logical_date" });
}

/** The time the Dag run was queued. */
export function dagRunQueuedAt(): DeadlineReference {
  return new DeadlineReference({ kind: "dag_run_queued_at" });
}

/**
 * A fixed time. A string needs an offset, such as `"2026-12-31T00:00:00+01:00"`, since a time with
 * none would depend on the machine that reads it.
 */
export function fixedDatetime(at: Date | string): DeadlineReference {
  const label = "fixedDatetime()";
  let instant: number | undefined;
  if (at instanceof Date) {
    instant = at.getTime();
  } else if (typeof at === "string") {
    instant = parseOffsetDateTime(at);
    if (instant === undefined) {
      throw new Error(
        `${label} takes an ISO 8601 date and time with an offset, such as ` +
          `"2026-12-31T00:00:00+01:00", not ${JSON.stringify(at)}`,
      );
    }
  } else {
    throw new Error(`${label} takes a Date or a string, not ${describeType(at)}`);
  }
  if (Number.isNaN(instant) || !isPythonDatetimeInstant(instant)) {
    throw new Error(`${label} takes a time from the year 1 to 9999`);
  }
  // One form with an offset, which every Python version reads.
  const text = new Date(instant).toISOString().replace("Z", "+00:00");
  return new DeadlineReference({ kind: "fixed_datetime", at: text });
}

/** What {@link averageRuntime} takes. */
export interface AverageRuntimeOptions {
  /** How many of the latest successful runs the average covers. Default: 10. */
  readonly maxRuns?: number;
  /** How many runs the average needs before the alert can fire. Default: `maxRuns`. */
  readonly minRuns?: number;
}

const DEFAULT_MAX_RUNS = 10;

function checkRuns(label: string, name: string, value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "number" || !Number.isInteger(value) || value < 1) {
    throw new Error(`${label} ${name} must be a positive integer, not ${describeType(value)}`);
  }
  return value;
}

/**
 * The time the alert is created plus the average runtime of the Dag's latest successful runs. The
 * alert never fires while fewer than `minRuns` runs have succeeded.
 */
export function averageRuntime(options: AverageRuntimeOptions = {}): DeadlineReference {
  const label = "averageRuntime()";
  const known = checkOptions(label, options, ["maxRuns", "minRuns"]);
  const maxRuns = checkRuns(label, "maxRuns", known["maxRuns"]);
  const minRuns = checkRuns(label, "minRuns", known["minRuns"]);
  if (minRuns !== undefined && minRuns > (maxRuns ?? DEFAULT_MAX_RUNS)) {
    throw new Error(
      `${label} minRuns (${minRuns}) cannot exceed maxRuns (${maxRuns ?? DEFAULT_MAX_RUNS})`,
    );
  }
  return new DeadlineReference({
    kind: "average_runtime",
    ...(maxRuns !== undefined && { max_runs: maxRuns }),
    ...(minRuns !== undefined && { min_runs: minRuns }),
  });
}
