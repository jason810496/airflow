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

// Callbacks and deadline alerts on a Dag definition.
//
// `ts_callbacks` has Dag callbacks (a function and a Python callback), task callbacks of every type,
// and three deadline alerts: a function, a Python callback and a plugin's reference. Trigger it with
// `{"fail": true}` to make `boom` fail. The other Dags each show one case: a deadline that passes
// (`ts_callbacks_deadline`), a Dag callback that throws (`ts_callbacks_throw`), a task that Airflow
// fails after its runtime is gone (`ts_callbacks_interrupt`), a failure callback that holds its task
// in `running` and a skipped task (`ts_callbacks_window`), and a success callback that outlasts
// `[core] task_success_overtime` (`ts_callbacks_overtime`).
//
// Every function appends a line to `ts-callbacks.jsonl` in `$CALLBACK_MARK_DIR` (default `/tmp`), and
// the plugins `callbacks_plugin` and `callbacks_listener` write `py-callbacks.jsonl` and
// `listener.jsonl` there. A Dag and a deadline callback run outside the task, so those files are the
// way to see them. Set the variable where the Dag processor and the workers run.
//
// `ts_callbacks_stub` is a Python Dag whose stub tasks are TaskHandlers here. A stub TaskHandler
// takes no callbacks, and the Dag's own callback still runs.

import { appendFileSync, mkdirSync } from "node:fs";
import { join } from "node:path";

import {
  Bundle,
  Dag,
  getContext,
  SkipError,
  TaskHandler,
  type CallbackContext,
} from "@apache-airflow/ts-sdk";
import * as deadlines from "@apache-airflow/ts-sdk/deadlines";
import { callbackRef, deadlineReferenceRef } from "@apache-airflow/ts-sdk/python";

const MARK_DIR = process.env["CALLBACK_MARK_DIR"] ?? "/tmp";
const MARK_FILE = join(MARK_DIR, "ts-callbacks.jsonl");

function mark(name: string, ctx: CallbackContext): void {
  console.log(`callback: ${name}`);
  const line = {
    name,
    source: ctx.source,
    task: ctx.ti?.taskId ?? null,
    try: ctx.ti?.tryNumber ?? null,
    run: ctx.dagRun?.runId ?? ctx.ti?.dagRun?.runId ?? null,
    error: ctx.error,
    reason: ctx.reason,
    deadline: ctx.deadline?.id ?? null,
  };
  mkdirSync(MARK_DIR, { recursive: true });
  appendFileSync(MARK_FILE, `${JSON.stringify(line)}\n`);
}

// A deadline function is found by its name, so it is a named function and not an arrow function.
function escalate(ctx: CallbackContext): void {
  mark("escalate", ctx);
}
function notifyTeam(ctx: CallbackContext): void {
  mark("notifyTeam", ctx);
}
function page(ctx: CallbackContext): void {
  mark("page", ctx);
}
function pageTask(ctx: CallbackContext): void {
  mark("pageTask", ctx);
}
function explode(): void {
  throw new Error("explode failed on purpose");
}
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

const taskCallbacks = (name: string) => ({
  onExecuteCallback: (ctx: CallbackContext) => mark(`onExecute:${name}`, ctx),
  onSuccessCallback: (ctx: CallbackContext) => mark(`onSuccess:${name}`, ctx),
  onFailureCallback: [
    (ctx: CallbackContext) => mark(`onFailure:${name}`, ctx),
    callbackRef("callbacks_plugin.notify", { channel: `#${name}` }),
  ],
  onRetryCallback: (ctx: CallbackContext) => mark(`onRetry:${name}`, ctx),
  onSkippedCallback: (ctx: CallbackContext) => mark(`onSkipped:${name}`, ctx),
});

export const dag = new Dag("ts_callbacks", {
  queue: "typescript",
  catchup: false,
  tags: ["typescript", "callbacks"],
  onSuccessCallback: [notifyTeam, callbackRef("callbacks_plugin.notify", { channel: "#ops" })],
  onFailureCallback: page,
  deadline: [
    { name: "sla", reference: deadlines.dagRunQueuedAt(), interval: 3600, callback: escalate },
    {
      name: "py",
      reference: deadlines.dagRunLogicalDate(),
      interval: 7200,
      callback: callbackRef("callbacks_plugin.notify", { channel: "#late" }),
    },
    {
      name: "rt",
      reference: deadlineReferenceRef("callbacks_plugin.EveryRun", {}),
      interval: 600,
      callback: escalate,
    },
  ],
});

const ok = dag.task("ok", async () => "fine", taskCallbacks("ok"));

const flaky = dag.task(
  "flaky",
  async () => {
    if (getContext().ti.tryNumber === 1) throw new Error("flaky first try");
    return "second try";
  },
  { retries: 1, retryDelay: 2, ...taskCallbacks("flaky") },
);

const boom = dag.task(
  "boom",
  async () => {
    if (getContext().dagRun.conf["fail"] === true) throw new Error("boom failed");
    return "boom survived";
  },
  { retries: 0, ...taskCallbacks("boom") },
);

ok().before(flaky(), boom());

// The task outlives a 5 second alert. The alert's callback runs while the run goes on and does not
// change its result.
export const deadlineDag = new Dag("ts_callbacks_deadline", {
  queue: "typescript",
  catchup: false,
  tags: ["typescript", "callbacks"],
  deadline: [
    { name: "sla", reference: deadlines.dagRunQueuedAt(), interval: 5, callback: escalate },
  ],
});
deadlineDag.task("slow", async () => {
  await sleep(30_000);
  return "done";
})();

// A failing Dag whose second failure callback throws. The callbacks around it still run.
export const throwDag = new Dag("ts_callbacks_throw", {
  queue: "typescript",
  catchup: false,
  tags: ["typescript", "callbacks"],
  onFailureCallback: [page, explode, notifyTeam],
});
throwDag.task("boom", async () => {
  throw new Error("boom in throw dag");
})();

// The task kills its supervisor, so no state is reported and Airflow fails the task. The failure
// callback of such a task runs in the Dag processor.
export const interruptDag = new Dag("ts_callbacks_interrupt", {
  queue: "typescript",
  catchup: false,
  tags: ["typescript", "callbacks"],
});
interruptDag.task(
  "slow",
  async () => {
    process.kill(process.ppid, "SIGKILL");
    await sleep(300_000);
  },
  { retries: 0, onFailureCallback: pageTask, onRetryCallback: pageTask },
)();

// The state callback of a task runs after its state is sent. `fail_slow` holds the failed task
// instance in `running` while its failure callback sleeps, and `skip_me` skips itself.
export const windowDag = new Dag("ts_callbacks_window", {
  queue: "typescript",
  catchup: false,
  tags: ["typescript", "callbacks"],
});
windowDag.task(
  "fail_slow",
  async () => {
    throw new Error("fail_slow failed on purpose");
  },
  {
    retries: 0,
    onFailureCallback: async (ctx: CallbackContext) => {
      mark("onFailure:fail_slow:start", ctx);
      await sleep(8_000);
      mark("onFailure:fail_slow:end", ctx);
    },
  },
)();
windowDag.task(
  "skip_me",
  async () => {
    throw new SkipError("nothing to do");
  },
  taskCallbacks("skip_me"),
)();

// An onSuccessCallback that runs longer than `[core] task_success_overtime` (20 seconds by default)
// is stopped with the runtime, and the task stays success.
export const overtimeDag = new Dag("ts_callbacks_overtime", {
  queue: "typescript",
  catchup: false,
  tags: ["typescript", "callbacks"],
});
overtimeDag.task("late_success", async () => "done", {
  onSuccessCallback: [
    async (ctx: CallbackContext) => {
      mark("onSuccess:late_success:start", ctx);
      await sleep(60_000);
      mark("onSuccess:late_success:end", ctx);
    },
    callbackRef("callbacks_plugin.notify", { channel: "#late_success" }),
  ],
})();

const STUB_DAG = "ts_callbacks_stub";

const bundle = new Bundle();
bundle.register(
  dag,
  deadlineDag,
  throwDag,
  interruptDag,
  windowDag,
  overtimeDag,
  new TaskHandler(STUB_DAG, "stub_ok", async () => "stub ok"),
  new TaskHandler(STUB_DAG, "stub_fail", async () => {
    throw new Error("stub_fail failed on purpose");
  }),
);
await bundle.serve();
