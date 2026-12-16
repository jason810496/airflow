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

// Drives the runtime with a task's StartupDetails, through an in-process supervisor over the same
// frame codec the integration test uses, and reads what happens around the task's own code: the
// TaskStarted message first, `onExecuteCallback` before the code, and the function of the final
// state after the runtime has sent that state. `events` is one ordered list of what the runtime sent
// and what each function did.

import { createServer, type Server, type Socket } from "node:net";
import { decode, encode } from "@msgpack/msgpack";
import { describe, expect, it, vi } from "vitest";

import type { LogChannel } from "../../src/coordinator/log-channel.js";
import { startCoordinator } from "../../src/coordinator/runtime.js";
import { TaskCallbacks } from "../../src/coordinator/task-callbacks.js";
import { Asset } from "../../src/sdk/assets.js";
import { Bundle } from "../../src/sdk/bundle.js";
import type { CallbackContext } from "../../src/sdk/callbacks.js";
import { Dag } from "../../src/sdk/dag.js";
import { callbackRef } from "../../src/sdk/python.js";
import { RescheduleSignal } from "../../src/sdk/signals.js";
import { SkipError } from "../../src/sdk/skip.js";
import { getClient, type TaskContext } from "../../src/sdk/task.js";
import type { TaskClient } from "../../src/sdk/client.js";
import { TaskHandler } from "../../src/sdk/task-handler.js";

interface Run {
  readonly exitCodes: number[];
  readonly events: string[];
  readonly requests: Record<string, unknown>[];
  readonly response: Record<string, unknown> | null;
  readonly logRecords: Record<string, unknown>[];
}

interface Scenario {
  /** What `ti_context` adds to the run, such as `should_retry`. */
  readonly tiContext?: Record<string, unknown>;
  /** The reply to a request of this type, in place of an empty one. */
  readonly replies?: Record<string, { body: unknown; error?: unknown }>;
}

function frame(id: number, body: unknown, isResponse: boolean, error?: unknown): Buffer {
  const payload = Buffer.from(encode(isResponse ? [id, body, error ?? null] : [id, body]));
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length, 0);
  return Buffer.concat([header, payload]);
}

function listen(): Promise<{ server: Server; port: number }> {
  return new Promise((resolve) => {
    const server = createServer();
    server.listen(0, "127.0.0.1", () => {
      resolve({ server, port: (server.address() as { port: number }).port });
    });
  });
}

const accept = (server: Server): Promise<Socket> =>
  new Promise((resolve) => server.once("connection", resolve));

function startup(taskId: string, tiContext: Record<string, unknown> = {}): unknown {
  return {
    type: "StartupDetails",
    ti: {
      id: "ti-1",
      dag_version_id: "dag-version-1",
      task_id: taskId,
      dag_id: "reports",
      run_id: "manual__1",
      try_number: 2,
      map_index: -1,
      hostname: "test-host",
      queue: "default",
    },
    dag_rel_path: "reports.py",
    bundle_info: { name: "dags", version: null },
    start_date: "2026-12-16T10:00:00Z",
    ti_context: {
      max_tries: 3,
      dag_run: {
        dag_id: "reports",
        run_id: "manual__1",
        run_after: "2026-12-16T10:00:00Z",
        run_type: "manual",
      },
      ...tiContext,
    },
    sentry_integration: "",
  };
}

/** The run of one task. `events` is shared with the functions under test, which add to it. */
async function runTask(
  bundle: Bundle,
  events: string[],
  taskId: string,
  scenario: Scenario = {},
): Promise<Run> {
  const comm = await listen();
  const logs = await listen();
  const commAccepted = accept(comm.server);
  const logsAccepted = accept(logs.server);
  const exitCodes: number[] = [];
  const done = startCoordinator(bundle, {
    commAddr: `127.0.0.1:${comm.port}`,
    logsAddr: `127.0.0.1:${logs.port}`,
    argv: [],
    exitProcess: (code): never => {
      exitCodes.push(code);
      throw new Error(`exit ${code}`);
    },
  }).catch((err: unknown) => {
    if (exitCodes.length === 0) throw err;
  });
  const [commSock, logsSock] = await Promise.all([commAccepted, logsAccepted]);
  commSock.write(frame(0, startup(taskId, scenario.tiContext), true));

  const requests: Record<string, unknown>[] = [];
  let response: Record<string, unknown> | null = null;
  const logChunks: Buffer[] = [];
  let pending: Buffer = Buffer.alloc(0);
  commSock.on("data", (chunk: Buffer) => {
    pending = Buffer.concat([pending, chunk]);
    while (pending.length >= 4) {
      const size = pending.readUInt32BE(0);
      if (pending.length < 4 + size) break;
      const parts = decode(pending.subarray(4, 4 + size)) as unknown[];
      pending = pending.subarray(4 + size);
      const body = parts[1] as Record<string, unknown>;
      if (parts.length === 2) {
        const type = String(body["type"]);
        events.push(`request:${type}`);
        requests.push(body);
        const reply = scenario.replies?.[type] ?? { body: null };
        commSock.write(frame(parts[0] as number, reply.body, true, reply.error));
      } else {
        events.push(`response:${String(body["type"])}`);
        response = body;
        // The supervisor acknowledges the terminal frame, which a runtime that is still running reads.
        commSock.write(frame(parts[0] as number, null, true));
      }
    }
  });
  logsSock.on("data", (chunk: Buffer) => logChunks.push(chunk));
  const ended = new Promise<void>((resolve) => commSock.on("end", () => resolve()));
  await Promise.all([done, ended]);
  comm.server.close();
  logs.server.close();

  const logRecords = Buffer.concat(logChunks)
    .toString("utf8")
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line) as Record<string, unknown>);
  return { exitCodes, events, requests, response, logRecords };
}

/** Resolves once the run's response is in `events`, so a function after it can be told apart. */
async function afterResponse(events: string[]): Promise<void> {
  for (let waited = 0; waited < 2000; waited += 10) {
    if (events.some((event) => event.startsWith("response:"))) break;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  // Long enough for the supervisor's acknowledgement of the response to reach the runtime.
  await new Promise((resolve) => setTimeout(resolve, 30));
}

const hasLog = (run: Run, event: string, fields: Record<string, unknown> = {}): boolean =>
  run.logRecords.some(
    (record) =>
      record["event"] === `[ts-sdk.runtime] ${event}` &&
      Object.entries(fields).every(([key, value]) => record[key] === value),
  );

/** Records `name` once the response is in, with the context the function was given. */
function after(events: string[], name: string, seen: CallbackContext[] = []) {
  return async (ctx: CallbackContext): Promise<void> => {
    await afterResponse(events);
    events.push(name);
    seen.push(ctx);
  };
}

describe("TaskStarted", () => {
  it("is the first message of a task of a Dag definition, before anything the task asks for", async () => {
    const events: string[] = [];
    const dag = new Dag("reports", { schedule: "0 6 * * *", tags: ["etl", "eu"] });
    dag.task("load", async () => {
      await getClient().getVariable("limit");
    })();

    const run = await runTask(new Bundle(dag), events, "load", {
      replies: { GetVariable: { body: { type: "VariableResult", key: "limit", value: "42" } } },
    });

    expect(events.slice(0, 3)).toEqual([
      "request:TaskStarted",
      "request:GetVariable",
      "response:SucceedTask",
    ]);
    expect(run.requests[0]).toEqual({
      type: "TaskStarted",
      task_type: "TypeScriptOperator",
      owner: "airflow",
      inlets: [],
      outlets: [],
      dag: {
        owner: "airflow",
        tags: ["etl", "eu"],
        timetable: {
          __type: "airflow.timetables.trigger.CronTriggerTimetable",
          __var: { expression: "0 6 * * *", timezone: "UTC", interval: 0, run_immediately: false },
        },
      },
    });
  });

  it("lists the assets the task declares and the owners of the Dag", async () => {
    const events: string[] = [];
    const orders = new Asset({ name: "orders", uri: "s3://bucket/orders" });
    const dag = new Dag("reports");
    dag.task("load", async () => undefined, { owner: "etl", outlets: [orders] })();
    dag.task("report", async () => undefined, { owner: "bi" })();

    const run = await runTask(new Bundle(dag), events, "load");

    expect(run.requests[0]).toMatchObject({
      owner: "etl",
      outlets: [{ type: "Asset", name: "orders", uri: "s3://bucket/orders" }],
      dag: { owner: "bi, etl" },
    });
  });

  it("is not sent by a stub TaskHandler, whose Dag is Python's", async () => {
    const events: string[] = [];
    const bundle = new Bundle(new TaskHandler("reports", "load", async () => undefined));

    const run = await runTask(bundle, events, "load");

    expect(run.requests).toEqual([]);
    expect(run.response).toMatchObject({ type: "SucceedTask" });
  });

  it("is only logged when the supervisor refuses it, and the task still runs", async () => {
    const events: string[] = [];
    const dag = new Dag("reports");
    dag.task("load", async () => {
      events.push("handler");
    })();

    const run = await runTask(new Bundle(dag), events, "load", {
      replies: { TaskStarted: { body: { type: "ErrorResponse", error: "unknown_request" } } },
    });

    expect(events).toEqual(["request:TaskStarted", "handler", "response:SucceedTask"]);
    expect(hasLog(run, "Supervisor did not take TaskStarted", { error: "unknown_request" })).toBe(
      true,
    );
  });
});

describe("the callbacks of a task's own run", () => {
  it("runs onExecuteCallback before the task and onSuccessCallback after the response", async () => {
    const events: string[] = [];
    const seen: CallbackContext[] = [];
    const dag = new Dag("reports");
    dag.task(
      "load",
      async () => {
        events.push("handler");
        return "done";
      },
      {
        onExecuteCallback: (ctx) => void (events.push("onExecute"), seen.push(ctx)),
        onSuccessCallback: after(events, "onSuccess", seen),
        onFailureCallback: () => void events.push("onFailure"),
      },
    )();

    const run = await runTask(new Bundle(dag), events, "load");

    expect(events).toEqual([
      "request:TaskStarted",
      "onExecute",
      "handler",
      "request:SetXCom",
      "response:SucceedTask",
      "onSuccess",
    ]);
    expect(run.exitCodes).toEqual([]);
    expect(
      run.logRecords.some((record) => String(record["event"]).includes("Unexpected supervisor")),
    ).toBe(false);
    expect(seen).toHaveLength(2);
    for (const ctx of seen) {
      expect(ctx).toMatchObject({
        source: "task",
        error: null,
        reason: null,
        dagRun: null,
        ti: { taskId: "load", dagId: "reports", runId: "manual__1", tryNumber: 2, mapIndex: -1 },
      });
      expect(ctx.ti?.dagRun?.runId).toBe("manual__1");
    }
  });

  it("runs the functions of a list in the order they are written", async () => {
    const events: string[] = [];
    const dag = new Dag("reports");
    dag.task("load", async () => undefined, {
      onSuccessCallback: [after(events, "first"), after(events, "second")],
    })();

    await runTask(new Bundle(dag), events, "load");

    expect(events.slice(-2)).toEqual(["first", "second"]);
  });

  it("sends the error with a failure and runs onFailureCallback after the response", async () => {
    const events: string[] = [];
    const seen: CallbackContext[] = [];
    const dag = new Dag("reports");
    dag.task(
      "load",
      async () => {
        throw new Error("the upstream is down");
      },
      {
        onFailureCallback: after(events, "onFailure", seen),
        onRetryCallback: () => void events.push("onRetry"),
        onSuccessCallback: () => void events.push("onSuccess"),
      },
    )();

    const run = await runTask(new Bundle(dag), events, "load");

    expect(run.response).toMatchObject({
      type: "TaskState",
      state: "failed",
      error: "the upstream is down",
    });
    expect(events.slice(-2)).toEqual(["response:TaskState", "onFailure"]);
    expect(seen[0]).toMatchObject({ source: "task", error: "the upstream is down" });
  });

  it("sends the error with a retry and runs onRetryCallback", async () => {
    const events: string[] = [];
    const seen: CallbackContext[] = [];
    const dag = new Dag("reports");
    dag.task(
      "load",
      async () => {
        throw new Error("flaky");
      },
      {
        onRetryCallback: after(events, "onRetry", seen),
        onFailureCallback: () => void events.push("onFailure"),
      },
    )();

    const run = await runTask(new Bundle(dag), events, "load", {
      tiContext: { should_retry: true },
    });

    expect(run.response).toMatchObject({ type: "RetryTask", error: "flaky" });
    expect(events.slice(-2)).toEqual(["response:RetryTask", "onRetry"]);
    expect(seen[0]?.error).toBe("flaky");
  });

  it("runs onSkippedCallback for a task that skipped itself", async () => {
    const events: string[] = [];
    const dag = new Dag("reports");
    dag.task(
      "load",
      async () => {
        throw new SkipError("nothing to load");
      },
      {
        onSkippedCallback: after(events, "onSkipped"),
        onSuccessCallback: () => void events.push("onSuccess"),
      },
    )();

    const run = await runTask(new Bundle(dag), events, "load");

    expect(run.response).toMatchObject({ type: "TaskState", state: "skipped" });
    expect(events.slice(-2)).toEqual(["response:TaskState", "onSkipped"]);
  });

  it("runs no state callback for a task that is rescheduled, which has not ended", async () => {
    const events: string[] = [];
    const dag = new Dag("reports");
    dag.task(
      "wait",
      async () => {
        throw new RescheduleSignal(new Date("2026-12-16T12:00:00Z"));
      },
      {
        onExecuteCallback: () => void events.push("onExecute"),
        onSuccessCallback: () => void events.push("onSuccess"),
        onFailureCallback: () => void events.push("onFailure"),
        onRetryCallback: () => void events.push("onRetry"),
      },
    )();

    const run = await runTask(new Bundle(dag), events, "wait");

    expect(run.response).toMatchObject({ type: "RescheduleTask" });
    expect(events).toEqual(["request:TaskStarted", "onExecute", "response:RescheduleTask"]);
  });

  it("swallows a function that throws, so the task and the other functions are not affected", async () => {
    const events: string[] = [];
    const dag = new Dag("reports");
    dag.task("load", async () => undefined, {
      onExecuteCallback: () => {
        throw new Error("on execute broke");
      },
      onSuccessCallback: [
        () => {
          throw new Error("on success broke");
        },
        async () => void events.push("still runs"),
      ],
    })();

    const run = await runTask(new Bundle(dag), events, "load");

    expect(run.response).toMatchObject({ type: "SucceedTask" });
    expect(run.exitCodes).toEqual([]);
    expect(events).toContain("still runs");
    expect(hasLog(run, "Callback failed", { error: "on execute broke" })).toBe(true);
    expect(hasLog(run, "Callback failed", { error: "on success broke" })).toBe(true);
  });

  it("lets a function use getClient() once the task has ended", async () => {
    const events: string[] = [];
    let limit: string | null = null;
    const dag = new Dag("reports");
    dag.task("load", async () => undefined, {
      onSuccessCallback: async () => {
        await afterResponse(events);
        limit = await getClient().getVariable("limit");
      },
    })();

    const run = await runTask(new Bundle(dag), events, "load", {
      replies: { GetVariable: { body: { type: "VariableResult", key: "limit", value: "42" } } },
    });

    expect(limit).toBe("42");
    expect(events.slice(-2)).toEqual(["response:SucceedTask", "request:GetVariable"]);
    expect(run.exitCodes).toEqual([]);
  });

  it("does not run a Python callback, which the supervisor runs", async () => {
    const events: string[] = [];
    const dag = new Dag("reports");
    dag.task("load", async () => undefined, {
      onSuccessCallback: [
        callbackRef("plugin.notify", { channel: "#ops" }),
        after(events, "function"),
      ],
    })();

    await runTask(new Bundle(dag), events, "load");

    expect(events.at(-1)).toBe("function");
  });

  it("runs none for a task with no callbacks", async () => {
    const events: string[] = [];
    const dag = new Dag("reports");
    dag.task("load", async () => undefined)();

    const run = await runTask(new Bundle(dag), events, "load");

    expect(run.exitCodes).toEqual([]);
    expect(hasLog(run, "Running callback")).toBe(false);
  });
});

describe("TaskCallbacks", () => {
  const logs = { debug: vi.fn(), info: vi.fn(), warning: vi.fn(), error: vi.fn() };
  const ctx = {
    ti: { taskId: "load", mapIndex: -1, tryNumber: 1, dagId: "reports", runId: "r1", dagRun: null },
  } as unknown as TaskContext;
  const client = {} as unknown as TaskClient;

  function armed(signal: AbortSignal, ...functions: (() => void)[]): TaskCallbacks {
    const dag = new Dag("reports");
    dag.task("load", async () => undefined, { onSuccessCallback: functions })();
    const callbacks = new TaskCallbacks(logs as unknown as LogChannel, signal);
    callbacks.arm({ dag, ctx, client });
    return callbacks;
  }

  const success = { type: "SucceedTask" } as never;

  it("runs nothing until it is armed", async () => {
    const callbacks = new TaskCallbacks(
      logs as unknown as LogChannel,
      new AbortController().signal,
    );

    await callbacks.runOnExecute();
    await callbacks.runOnEnd(success);

    expect(logs.info).not.toHaveBeenCalled();
  });

  it("stops before the next function once Airflow stops the runtime", async () => {
    const controller = new AbortController();
    const ran: string[] = [];
    const callbacks = armed(
      controller.signal,
      () => {
        ran.push("first");
        controller.abort();
      },
      () => void ran.push("second"),
    );

    await callbacks.runOnEnd(success);

    expect(ran).toEqual(["first"]);
    expect(logs.warning).toHaveBeenCalledWith("Task callbacks stopped by an abort signal", {
      task_id: "load",
    });
  });

  it.each([
    [{ type: "DeferTask", state: "deferred" }],
    [{ type: "AwaitInputTask", state: "awaiting_input" }],
    [{ type: "RescheduleTask", state: "up_for_reschedule" }],
    [{ type: "TaskState", state: "removed" }],
  ])("runs no state callback for %j, which has not ended", async (outcome) => {
    const ran: string[] = [];
    const callbacks = armed(new AbortController().signal, () => void ran.push("success"));

    await callbacks.runOnEnd(outcome as never);

    expect(ran).toEqual([]);
  });
});
