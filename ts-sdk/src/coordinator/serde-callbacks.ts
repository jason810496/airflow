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

// The callbacks and deadline alerts of a Dag, as the raw fields the Dag processor reads. A callback
// function stays in the bundle, so the Dag gets only the `has_on_*_callback` flag of its type. A
// Python callback and a deadline alert are written out, and Airflow builds them when it parses the
// Dag: `callback_defs` for a Dag or a task, and `deadline` for the alerts. See
// `airflow-core/src/airflow/dag_processing/post_parse/callbacks.py` for the form it reads.

import type { JsonValue } from "../sdk/client-types.js";
import {
  PythonAsyncCallbackRef,
  PythonCallbackRef,
  pythonAsyncCallbackForm,
  pythonCallbackForm,
} from "../sdk/callback-refs.js";
import type { CallbackFn } from "../sdk/callbacks.js";
import { toCallbackList } from "../sdk/dag-callbacks.js";
import type { DagSpec } from "../sdk/dag.js";
import { readDeadlineReference } from "../sdk/deadline-reference.js";
import type { DeadlineAlert } from "../sdk/deadlines.js";

type RawObject = { [key: string]: JsonValue };

/**
 * The `has_on_*_callback` flags and the `callback_defs` that a Dag or a task writes for the callbacks
 * in `spec`, where `fields` maps each callback field to its callback type. A flag is true for a
 * type with any callback, and `callback_defs` holds the Python callbacks, by type, in the order
 * they were written.
 */
export function serializeCallbackFields(
  label: string,
  spec: object,
  fields: Readonly<Record<string, string>>,
): RawObject {
  const out: RawObject = {};
  const defs: RawObject = {};
  for (const [field, type] of Object.entries(fields)) {
    const callbacks = toCallbackList(
      `${field} of ${label}`,
      (spec as Record<string, unknown>)[field],
    );
    if (callbacks.length === 0) continue;
    out[`has_${type}`] = true;
    const references = callbacks.filter((callback) => callback instanceof PythonCallbackRef);
    if (references.length > 0) defs[type] = references.map(rawPythonCallback);
  }
  if (Object.keys(defs).length > 0) out["callback_defs"] = defs;
  return out;
}

/** Whether `spec` sets a callback function, of any type in `fields`. */
export function hasCallbackFunction(
  spec: object,
  fields: Readonly<Record<string, string>>,
): boolean {
  return Object.keys(fields).some((field) =>
    toCallbackList(field, (spec as Record<string, unknown>)[field]).some(
      (callback) => typeof callback === "function",
    ),
  );
}

function rawPythonCallback(ref: PythonCallbackRef): RawObject {
  const { path, kwargs, executor } = pythonCallbackForm(ref);
  return { kind: "python_sync", path, kwargs, ...(executor !== undefined && { executor }) };
}

/**
 * The queue and executor of the Dag's callback functions: `callbackQueue` or else `queue`, and
 * `callbackExecutor` or else `executor`. Each is left out when nothing sets it.
 */
export function callbackRoute(spec: DagSpec): { queue?: string; executor?: string } {
  const queue = spec.callbackQueue ?? spec.queue;
  const executor = spec.callbackExecutor ?? spec.executor;
  return {
    ...(queue !== undefined && { queue }),
    ...(executor !== undefined && { executor }),
  };
}

/** The `deadline` of a Dag: its alerts, or `null` for a Dag with none. */
export function serializeDeadline(spec: DagSpec): JsonValue[] | null {
  if (spec.deadline === undefined) return null;
  return spec.deadline.map((alert, index) => rawAlert(spec, alert, index));
}

function rawAlert(spec: DagSpec, alert: DeadlineAlert, index: number): RawObject {
  const reference = readDeadlineReference(alert.reference, `deadline[${index}] reference`);
  return {
    ...(alert.name !== undefined && { name: alert.name }),
    reference: { ...reference },
    interval: alert.interval,
    callback: rawAlertCallback(spec, alert),
  };
}

function rawAlertCallback(spec: DagSpec, alert: DeadlineAlert): RawObject {
  const { callback } = alert;
  if (callback instanceof PythonCallbackRef) return rawPythonCallback(callback);
  if (callback instanceof PythonAsyncCallbackRef) {
    const { path, kwargs, queue } = pythonAsyncCallbackForm(callback);
    return { kind: "python_async", path, kwargs, ...(queue !== undefined && { queue }) };
  }
  // An alert that sets a queue keeps its own executor, else the team's default. One that sets none
  // takes the Dag's pair.
  const route =
    alert.queue !== undefined
      ? { queue: alert.queue, ...(alert.executor !== undefined && { executor: alert.executor }) }
      : callbackRoute(spec);
  return { kind: "sdk_function", path: (callback as CallbackFn).name, ...route };
}
