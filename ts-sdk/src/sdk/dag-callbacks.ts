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

// What a Dag and its tasks may declare as callbacks and deadline alerts, checked when the Dag or the
// task is built. A callback function runs through a coordinator, which a queue picks, so a Dag that
// has one needs a queue to send it to.

import { DUPLICATE_COPY_HINT } from "./brand.js";
import {
  hasCallbackRefBrand,
  PythonAsyncCallbackRef,
  PythonCallbackRef,
  pythonCallbackForm,
} from "./callback-refs.js";
import type { Callback, CallbackFn } from "./callbacks.js";
import { isPlainRecord } from "./dag.js";
import { hasDeadlineReferenceBrand, readDeadlineReference } from "./deadline-reference.js";
import { describeType } from "./plain-json.js";

const ALERT_KEYS: ReadonlySet<string> = new Set([
  "name",
  "reference",
  "interval",
  "callback",
  "queue",
  "executor",
]);

/** The callback fields of a Dag, by the callback type they set. */
export const DAG_CALLBACK_FIELDS = {
  onSuccessCallback: "on_success_callback",
  onFailureCallback: "on_failure_callback",
} as const;

/** The callback fields of a task, by the callback type they set. */
export const TASK_CALLBACK_FIELDS = {
  onExecuteCallback: "on_execute_callback",
  onSuccessCallback: "on_success_callback",
  onFailureCallback: "on_failure_callback",
  onRetryCallback: "on_retry_callback",
  onSkippedCallback: "on_skipped_callback",
} as const;

/**
 * Internal: the callbacks `value` holds, in order, or none for `undefined`. Each must be a function
 * or a `callbackRef()` without an `executor`, which only a deadline alert takes. `label` names the
 * field in an error.
 */
export function toCallbackList(label: string, value: unknown): readonly Callback[] {
  if (value === undefined) return [];
  const items: readonly unknown[] = Array.isArray(value) ? value : [value];
  items.forEach((item, index) => {
    const where = Array.isArray(value) ? `${label}[${index}]` : label;
    if (typeof item === "function") return;
    if (item instanceof PythonCallbackRef) {
      if (pythonCallbackForm(item).executor !== undefined) {
        throw new Error(
          `${where} sets an executor, which only the callback of a deadline alert takes`,
        );
      }
      return;
    }
    if (item instanceof PythonAsyncCallbackRef) {
      throw new Error(`${where} is an asyncCallbackRef(), which only a deadline alert takes`);
    }
    if (hasCallbackRefBrand(item)) throw new Error(`${where} ${DUPLICATE_COPY_HINT}`);
    throw new Error(
      `${where} must be a function or a callbackRef(), or an array of them, not ${describeType(item)}`,
    );
  });
  return items as readonly Callback[];
}

/** Internal: whether `value` is one of the objects a callback field holds, from any copy of this package. */
export function isCallbackObject(value: unknown): boolean {
  return hasCallbackRefBrand(value) || hasDeadlineReferenceBrand(value);
}

/** Internal: check the callbacks a task spec sets. `owner` names the task in an error. */
export function checkTaskCallbacks(owner: string, spec: Readonly<Record<string, unknown>>): void {
  for (const field of Object.keys(TASK_CALLBACK_FIELDS)) {
    toCallbackList(`${field} in the spec for ${owner}`, spec[field]);
  }
}

function checkNonBlank(label: string, value: unknown): void {
  if (value !== undefined && (typeof value !== "string" || value.trim() === "")) {
    throw new Error(`${label} must be a non-blank string, not ${describeType(value)}`);
  }
}

/**
 * Internal: check the callbacks, the deadline alerts and the executor settings a Dag spec sets.
 * `owner` names the Dag in an error.
 */
export function checkDagCallbacks(owner: string, spec: Readonly<Record<string, unknown>>): void {
  for (const name of ["executor", "callbackQueue", "callbackExecutor"]) {
    checkNonBlank(`${name} in the spec for ${owner}`, spec[name]);
  }
  let hasFunction = false;
  for (const field of Object.keys(DAG_CALLBACK_FIELDS)) {
    const list = toCallbackList(`${field} in the spec for ${owner}`, spec[field]);
    hasFunction ||= list.some((callback) => typeof callback === "function");
  }
  const needsQueue = checkAlerts(owner, spec["deadline"]);
  if (
    (hasFunction || needsQueue) &&
    spec["callbackQueue"] === undefined &&
    spec["queue"] === undefined
  ) {
    throw new Error(
      `${owner} has a callback function, which runs through a coordinator, so its spec needs a ` +
        'callbackQueue or a queue, such as queue: "default" when the default queue maps to the coordinator',
    );
  }
}

// Returns whether an alert runs a function on the Dag's own queue.
function checkAlerts(owner: string, value: unknown): boolean {
  if (value === undefined) return false;
  if (!Array.isArray(value)) {
    throw new Error(
      `deadline in the spec for ${owner} must be an array of deadline alerts, not ${describeType(value)}`,
    );
  }
  const functions = new Map<string, CallbackFn>();
  let usesDagQueue = false;
  value.forEach((alert: unknown, index) => {
    const label = `deadline[${index}] in the spec for ${owner}`;
    const callback = checkAlert(label, alert);
    if (callback === undefined) return;
    const { name } = callback;
    const other = functions.get(name);
    if (other !== undefined && other !== callback) {
      throw new Error(
        `${label} calls a function named "${name}", and another deadline alert of the Dag calls a ` +
          "different function of that name. The runtime finds the function by its name, so give each its own",
      );
    }
    functions.set(name, callback);
    usesDagQueue ||= (alert as { queue?: unknown }).queue === undefined;
  });
  return usesDagQueue;
}

// Returns the function the alert calls, or nothing for a Python callback.
function checkAlert(label: string, alert: unknown): CallbackFn | undefined {
  if (!isPlainRecord(alert)) {
    throw new Error(`${label} must be an object, not ${describeType(alert)}`);
  }
  for (const key of Reflect.ownKeys(alert)) {
    if (typeof key !== "string" || !ALERT_KEYS.has(key)) {
      throw new Error(`Unknown option "${String(key)}" in ${label}`);
    }
  }
  if (alert["name"] !== undefined) checkNonBlank(`name of ${label}`, alert["name"]);
  readDeadlineReference(alert["reference"], `reference of ${label}`);
  const { interval, callback } = alert;
  if (typeof interval !== "number" || !Number.isFinite(interval) || interval < 0) {
    throw new Error(
      `interval of ${label} must be a finite number of seconds that is not negative, not ${describeType(interval)}`,
    );
  }
  checkNonBlank(`queue of ${label}`, alert["queue"]);
  checkNonBlank(`executor of ${label}`, alert["executor"]);
  if (typeof callback === "function") {
    checkFunctionName(label, callback);
    if (alert["executor"] !== undefined && alert["queue"] === undefined) {
      throw new Error(
        `${label} sets an executor without a queue, and the executor's default queue may have no coordinator`,
      );
    }
    return callback as CallbackFn;
  }
  if (callback instanceof PythonCallbackRef || callback instanceof PythonAsyncCallbackRef) {
    if (alert["queue"] !== undefined || alert["executor"] !== undefined) {
      throw new Error(
        `${label} sets a queue or an executor, which only a function callback takes; ` +
          "a callbackRef() takes an executor and an asyncCallbackRef() a queue",
      );
    }
    return undefined;
  }
  if (hasCallbackRefBrand(callback)) throw new Error(`callback of ${label} ${DUPLICATE_COPY_HINT}`);
  throw new Error(
    `callback of ${label} must be a named function, a callbackRef() or an asyncCallbackRef(), not ${describeType(callback)}`,
  );
}

function checkFunctionName(label: string, callback: { readonly name: string }): void {
  const { name } = callback;
  if (name === "" || name === "callback") {
    throw new Error(
      `callback of ${label} is an anonymous function, and the runtime finds the function by its ` +
        "name. Declare it with a name, as in function escalate(ctx) {...}, and pass that. An arrow " +
        'function written in the callback field is named "callback"',
    );
  }
}
