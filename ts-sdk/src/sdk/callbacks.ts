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

// The types of a callback. It is a function that runs in this SDK's runtime, or a reference to a
// Python function or class that Airflow runs by itself. The function takes the `CallbackContext` of
// the task, Dag run or deadline alert that fired it.

import type { PythonCallbackRef } from "./callback-refs.js";
import type { DagRun, TaskInstance } from "./task.js";

/** The deadline alert that fired a deadline callback, and the time it was due. */
export interface DeadlineInfo {
  /** Identifier of the missed deadline. */
  readonly id: string;
  /** When the deadline was due. */
  readonly deadlineTime: Date;
}

/**
 * The task instance of a task callback. It holds what Airflow knows of a task that may never have
 * started, so `dagRun` is `null` when the request has no run context, as for a task that ended in
 * the triggerer.
 */
export interface CallbackTaskInstance extends Pick<
  TaskInstance,
  "taskId" | "mapIndex" | "tryNumber" | "dagId" | "runId"
> {
  /** The Dag run of the task instance, or `null` when the request has none. */
  readonly dagRun: DagRun | null;
}

/**
 * What a callback function is given. Each value is held once: `ti` is set for a task callback, and
 * `dagRun` for a Dag or deadline callback, so a task callback reads its run from `ti.dagRun`.
 */
export interface CallbackContext {
  /** What fired the callback: a task, a Dag run, or a deadline alert. */
  readonly source: "task" | "dag" | "deadline";
  /** The task instance of a task callback, or `null`. */
  readonly ti: CallbackTaskInstance | null;
  /** The Dag run of a Dag or deadline callback, or `null`. */
  readonly dagRun: DagRun | null;
  /** The error that failed the task, for a failure or retry callback, or `null`. */
  readonly error: string | null;
  /** Why the Dag run ended, for a Dag callback, or `null`. */
  readonly reason: string | null;
  /** The missed deadline, for a deadline callback, or `null`. */
  readonly deadline: DeadlineInfo | null;
}

/** A callback that runs in this SDK's runtime. It may be async, and `getClient()` works inside it. */
export type CallbackFn = (ctx: CallbackContext) => void | Promise<void>;

/** A function that runs in the runtime, or a `callbackRef()` that Python runs. */
export type Callback = CallbackFn | PythonCallbackRef;

/** One callback or a list. A list runs in the order it is written. */
export type Callbacks = Callback | readonly Callback[];
