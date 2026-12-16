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

// The callback functions of a task's own run, which follow Python's task runner. `onExecuteCallback`
// runs before the task's code. The function of the state the task ends in runs after the runtime has
// sent that state, in the time `[core] task_success_overtime` leaves, and the supervisor stops the
// runtime when it passes. A task that is deferred, awaiting input, rescheduled or removed has not
// ended, so it runs none. A callback that throws is logged and never changes how the task ended. The
// Python callbacks of the task are not run here: the supervisor runs those.

import { buildTaskCallbackContext, runCallbackFunctions } from "./callback-runner.js";
import type { LogChannel } from "./log-channel.js";
import { toCallbackList } from "../sdk/dag-callbacks.js";
import type { CallbackFn } from "../sdk/callbacks.js";
import type { TaskClient } from "../sdk/client.js";
import { getDagTaskRecords, type Dag } from "../sdk/dag.js";
import type { OperatorOutcome } from "../sdk/operator.js";
import type { TaskContext } from "../sdk/task.js";

type TaskCallbackField =
  | "onExecuteCallback"
  | "onSuccessCallback"
  | "onFailureCallback"
  | "onRetryCallback"
  | "onSkippedCallback";

/** The callback that runs for the state `outcome` ends the task in, or none when it has not ended. */
function endCallbackField(outcome: OperatorOutcome): TaskCallbackField | undefined {
  switch (outcome.type) {
    case "SucceedTask":
      return "onSuccessCallback";
    case "RetryTask":
      return "onRetryCallback";
    case "TaskState":
      if (outcome.state === "failed") return "onFailureCallback";
      return outcome.state === "skipped" ? "onSkippedCallback" : undefined;
    default:
      return undefined;
  }
}

function errorOf(outcome: OperatorOutcome): string | null {
  return outcome.type === "RetryTask" || outcome.type === "TaskState"
    ? (outcome.error ?? null)
    : null;
}

interface ArmedTask {
  readonly dag: Dag;
  readonly ctx: TaskContext;
  readonly client: TaskClient;
}

/**
 * The callback functions of the task the runtime runs. Nothing runs until `arm()` says which task it
 * is, so a run that ends before the task is known, or a task of a Python Dag, runs none.
 */
export class TaskCallbacks {
  readonly #logs: LogChannel;
  readonly #signal: AbortSignal;
  #task: ArmedTask | undefined;

  /** `signal` stops the callbacks before the next one, when Airflow stops the runtime. */
  constructor(logs: LogChannel, signal: AbortSignal) {
    this.#logs = logs;
    this.#signal = signal;
  }

  /** Say which task runs, with the client its callbacks get from `getClient()`. */
  arm(task: ArmedTask): void {
    this.#task = task;
  }

  /** Run the functions of `onExecuteCallback`. */
  async runOnExecute(): Promise<void> {
    await this.#run("onExecuteCallback", null);
  }

  /** Run the functions of the state `outcome` ends the task in, after the runtime sent it. */
  async runOnEnd(outcome: OperatorOutcome): Promise<void> {
    const field = endCallbackField(outcome);
    if (field === undefined) return;
    const started = Date.now();
    await this.#run(field, errorOf(outcome));
    this.#logs.debug("Task callbacks done", { elapsed_ms: Date.now() - started });
  }

  async #run(field: TaskCallbackField, error: string | null): Promise<void> {
    const task = this.#task;
    if (task === undefined) return;
    const { ti } = task.ctx;
    const record = getDagTaskRecords(task.dag).get(ti.taskId);
    const callbacks = toCallbackList(`${field} of task "${ti.taskId}"`, record?.spec[field]).filter(
      (callback): callback is CallbackFn => typeof callback === "function",
    );
    if (callbacks.length === 0) return;
    const { aborted } = await runCallbackFunctions(callbacks, {
      context: buildTaskCallbackContext(task.ctx, error),
      client: task.client,
      logs: this.#logs,
      signal: this.#signal,
      fields: { task_id: ti.taskId, callback_type: field },
    });
    if (aborted)
      this.#logs.warning("Task callbacks stopped by an abort signal", { task_id: ti.taskId });
  }
}
