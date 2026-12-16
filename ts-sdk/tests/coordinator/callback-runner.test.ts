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

import { describe, expect, it, vi } from "vitest";

import {
  buildTaskCallbackContext,
  runCallbackFunctions,
  runCallbackRequest,
} from "../../src/coordinator/callback-runner.js";
import type { CommChannel } from "../../src/coordinator/comm-channel.js";
import type { LogChannel } from "../../src/coordinator/log-channel.js";
import type { CallbackStartupDetails } from "../../src/coordinator/protocol.js";
import { Bundle } from "../../src/sdk/bundle.js";
import { CallbackClientError } from "../../src/sdk/client.js";
import type { CallbackContext } from "../../src/sdk/callbacks.js";
import { Dag, type TaskSpec } from "../../src/sdk/dag.js";
import * as deadlines from "../../src/sdk/deadlines.js";
import { callbackRef } from "../../src/sdk/python.js";
import { getClient, getContext, type TaskContext } from "../../src/sdk/task.js";

const WIRE_RUN = {
  dag_id: "reports",
  run_id: "manual__1",
  run_after: "2026-12-16T10:00:00Z",
  logical_date: "2026-12-16T09:00:00Z",
  run_type: "manual",
  conf: { fail: true },
};

const BASE = {
  dag_rel_path: "reports.mjs",
  bundle_info: { name: "dags", version: null },
  start_date: "2026-12-16T10:00:00Z",
  sentry_integration: "",
};

function dagRequest(
  state: "success" | "failed",
  extra: Record<string, unknown> = {},
): CallbackStartupDetails {
  return {
    ...BASE,
    type: "DagCallbackStartupDetails",
    dag_id: "reports",
    run_id: "manual__1",
    dag_run: WIRE_RUN,
    state,
    reason: "task_failure",
    ...extra,
  } as unknown as CallbackStartupDetails;
}

function taskRequest(
  state: "failed" | "up_for_retry",
  extra: Record<string, unknown> = {},
): CallbackStartupDetails {
  return {
    ...BASE,
    type: "TaskCallbackStartupDetails",
    dag_id: "reports",
    run_id: "manual__1",
    ti: {
      id: "ti-1",
      task_id: "load",
      dag_id: "reports",
      run_id: "manual__1",
      try_number: 2,
      map_index: -1,
    },
    ti_context: { max_tries: 1, dag_run: WIRE_RUN },
    state,
    error: "heartbeat timeout",
    ...extra,
  } as unknown as CallbackStartupDetails;
}

function deadlineRequest(path: string): CallbackStartupDetails {
  return {
    ...BASE,
    type: "DeadlineCallbackStartupDetails",
    dag_id: "reports",
    run_id: "manual__1",
    dag_run: WIRE_RUN,
    path,
    deadline: { id: "dl-1", deadline_time: "2026-12-16T11:00:00Z" },
  } as unknown as CallbackStartupDetails;
}

function fakeLogs() {
  const logs = { debug: vi.fn(), info: vi.fn(), warning: vi.fn(), error: vi.fn() };
  return { logs: logs as unknown as LogChannel, mock: logs };
}

function fakeComm(reply: unknown = null) {
  const request = vi.fn(async (_body: unknown) => ({ body: reply }));
  return { comm: { request } as unknown as CommChannel, request };
}

interface RunOptions {
  readonly signal?: AbortSignal;
  readonly reply?: unknown;
}

async function run(dag: Dag, request: CallbackStartupDetails, options: RunOptions = {}) {
  const { logs, mock } = fakeLogs();
  const { comm, request: sent } = fakeComm(options.reply);
  const ok = await runCallbackRequest(
    request,
    new Bundle(dag),
    comm,
    logs,
    logs,
    options.signal ?? new AbortController().signal,
  );
  return { ok, logs: mock, sent };
}

function dagWith(spec: Record<string, unknown>, task?: TaskSpec): Dag {
  const dag = new Dag("reports", { queue: "typescript", ...spec });
  if (task) dag.task("load", async () => undefined, task)();
  return dag;
}

function errorFields(mock: ReturnType<typeof fakeLogs>["mock"], event: string) {
  return mock.error.mock.calls.filter(([name]) => name === event).map(([, fields]) => fields);
}

describe("a Dag callback", () => {
  it("runs the functions of the state in order, awaiting each, and leaves Python callbacks to Airflow", async () => {
    const calls: string[] = [];
    const first = async () => {
      await new Promise((resolve) => setTimeout(resolve, 5));
      calls.push("first");
    };
    const second = () => void calls.push("second");
    const dag = dagWith({
      onSuccessCallback: [first, callbackRef("my_plugin.alerts.notify"), second],
      onFailureCallback: () => void calls.push("failure"),
    });

    const { ok } = await run(dag, dagRequest("success"));

    expect(ok).toBe(true);
    expect(calls).toEqual(["first", "second"]);
  });

  it("runs the failure functions for a failed run, with the Dag run and the reason", async () => {
    const seen: CallbackContext[] = [];
    const dag = dagWith({
      onSuccessCallback: () => void seen.push({ source: "dag" } as CallbackContext),
      onFailureCallback: (ctx: CallbackContext) => void seen.push(ctx),
    });

    const { ok } = await run(dag, dagRequest("failed"));

    expect(ok).toBe(true);
    expect(seen).toHaveLength(1);
    expect(seen[0]).toMatchObject({
      source: "dag",
      ti: null,
      error: null,
      reason: "task_failure",
      deadline: null,
      dagRun: {
        dagId: "reports",
        runId: "manual__1",
        runType: "manual",
        logicalDate: new Date("2026-12-16T09:00:00Z"),
        conf: { fail: true },
      },
    });
    expect(Object.isFrozen(seen[0])).toBe(true);
  });

  it("gives a null Dag run when the request has none", async () => {
    let seen: CallbackContext | undefined;
    const dag = dagWith({ onFailureCallback: (ctx: CallbackContext) => void (seen = ctx) });

    const { ok } = await run(dag, dagRequest("failed", { dag_run: null, reason: null }));

    expect(ok).toBe(true);
    expect(seen).toMatchObject({ source: "dag", dagRun: null, reason: null });
  });

  it("succeeds without running anything when the state has no function", async () => {
    const calls: string[] = [];
    const dag = dagWith({
      onSuccessCallback: () => void calls.push("success"),
      onFailureCallback: callbackRef("my_plugin.alerts.notify"),
    });

    const { ok, logs } = await run(dag, dagRequest("failed"));

    expect(ok).toBe(true);
    expect(calls).toEqual([]);
    expect(logs.info).toHaveBeenCalledWith("No callback function to run", expect.any(Object));
  });

  it("fails when the bundle does not declare the Dag", async () => {
    const { ok, logs } = await run(
      dagWith({ onFailureCallback: () => undefined }),
      dagRequest("failed", { dag_id: "other" }),
    );

    expect(ok).toBe(false);
    expect(errorFields(logs, "Cannot run the callbacks")).toEqual([
      expect.objectContaining({ error: 'Dag "other" is not declared in this bundle' }),
    ]);
  });

  it("fails on a state it has no callbacks for", async () => {
    const dag = dagWith({ onFailureCallback: () => undefined });

    const { ok, logs } = await run(dag, dagRequest("running" as never));

    expect(ok).toBe(false);
    expect(errorFields(logs, "Cannot run the callbacks")).toEqual([
      expect.objectContaining({ error: expect.stringContaining("not running") }),
    ]);
  });

  it("logs a function that throws by name, runs the rest and fails", async () => {
    const calls: string[] = [];
    function broken(): void {
      throw new Error("pager down");
    }
    const dag = dagWith({
      onFailureCallback: [() => void calls.push("before"), broken, () => void calls.push("after")],
    });

    const { ok, logs } = await run(dag, dagRequest("failed"));

    expect(ok).toBe(false);
    expect(calls).toEqual(["before", "after"]);
    expect(errorFields(logs, "Callback failed")).toEqual([
      expect.objectContaining({ callback: "broken", error: "pager down", state: "failed" }),
    ]);
  });

  it("fails on a rejected async function and names an anonymous one", async () => {
    const dag = dagWith({
      onFailureCallback: [
        (async () => {
          throw new Error("late");
        }) as () => Promise<void>,
      ],
    });

    const { ok, logs } = await run(dag, dagRequest("failed"));

    expect(ok).toBe(false);
    expect(errorFields(logs, "Callback failed")).toEqual([
      expect.objectContaining({ callback: "<anonymous>", error: "late" }),
    ]);
  });

  it("stops before the next function once aborted", async () => {
    const controller = new AbortController();
    const calls: string[] = [];
    const dag = dagWith({
      onFailureCallback: [
        () => {
          calls.push("first");
          controller.abort(new Error("SIGTERM"));
        },
        () => void calls.push("second"),
      ],
    });

    const { ok, logs } = await run(dag, dagRequest("failed"), { signal: controller.signal });

    expect(ok).toBe(false);
    expect(calls).toEqual(["first"]);
    expect(errorFields(logs, "Callbacks stopped by an abort signal")).toHaveLength(1);
  });
});

describe("a task callback", () => {
  const callbacks = (calls: string[]): TaskSpec => ({
    onSuccessCallback: () => void calls.push("success"),
    onFailureCallback: (ctx: CallbackContext) => void calls.push(`failure ${ctx.error}`),
    onRetryCallback: (ctx: CallbackContext) => void calls.push(`retry ${ctx.error}`),
  });

  it("runs the failure functions of the task for a failed task, with its error", async () => {
    const calls: string[] = [];

    const { ok } = await run(dagWith({}, callbacks(calls)), taskRequest("failed"));

    expect(ok).toBe(true);
    expect(calls).toEqual(["failure heartbeat timeout"]);
  });

  it("runs the retry functions for a task that goes up for retry", async () => {
    const calls: string[] = [];

    const { ok } = await run(dagWith({}, callbacks(calls)), taskRequest("up_for_retry"));

    expect(ok).toBe(true);
    expect(calls).toEqual(["retry heartbeat timeout"]);
  });

  it("gives the task instance with its Dag run, and no top-level Dag run", async () => {
    let seen: CallbackContext | undefined;
    const dag = dagWith({}, { onFailureCallback: (ctx: CallbackContext) => void (seen = ctx) });

    await run(dag, taskRequest("failed"));

    expect(seen).toMatchObject({
      source: "task",
      dagRun: null,
      reason: null,
      deadline: null,
      error: "heartbeat timeout",
      ti: {
        taskId: "load",
        dagId: "reports",
        runId: "manual__1",
        tryNumber: 2,
        mapIndex: -1,
        dagRun: { runId: "manual__1", conf: { fail: true } },
      },
    });
  });

  it("gives a null Dag run and error when the request has no run context", async () => {
    let seen: CallbackContext | undefined;
    const dag = dagWith({}, { onFailureCallback: (ctx: CallbackContext) => void (seen = ctx) });

    await run(dag, taskRequest("failed", { ti_context: null, error: null }));

    expect(seen).toMatchObject({
      source: "task",
      error: null,
      ti: { taskId: "load", dagRun: null },
    });
  });

  it("gives the map index of a mapped task instance", async () => {
    let seen: CallbackContext | undefined;
    const dag = dagWith({}, { onFailureCallback: (ctx: CallbackContext) => void (seen = ctx) });
    const request = taskRequest("failed");
    (request as { ti: { map_index: number } }).ti.map_index = 3;

    await run(dag, request);

    expect(seen?.ti?.mapIndex).toBe(3);
  });

  it("fails when the Dag has no such task", async () => {
    const { ok, logs } = await run(
      dagWith({}, callbacks([])),
      taskRequest("failed", {
        ti: { id: "ti-2", task_id: "gone", dag_id: "reports", run_id: "r", try_number: 1 },
      }),
    );

    expect(ok).toBe(false);
    expect(errorFields(logs, "Cannot run the callbacks")).toEqual([
      expect.objectContaining({ error: 'Task "gone" is not a task of Dag "reports"' }),
    ]);
  });

  it("fails on a task state it has no callbacks for", async () => {
    const { ok } = await run(dagWith({}, callbacks([])), taskRequest("success" as never));

    expect(ok).toBe(false);
  });
});

describe("a deadline callback", () => {
  function escalate(ctx: CallbackContext): void {
    seen.push(ctx);
  }
  const seen: CallbackContext[] = [];

  const withAlert = () =>
    dagWith({
      deadline: [
        {
          name: "sla",
          reference: deadlines.dagRunQueuedAt(),
          interval: 3600,
          callback: escalate,
        },
        {
          reference: deadlines.dagRunLogicalDate(),
          interval: 60,
          callback: callbackRef("my_plugin.alerts.notify"),
        },
      ],
    });

  it("runs the function whose name is the path, with the Dag run and the deadline", async () => {
    seen.length = 0;

    const { ok } = await run(withAlert(), deadlineRequest("escalate"));

    expect(ok).toBe(true);
    expect(seen).toHaveLength(1);
    expect(seen[0]).toMatchObject({
      source: "deadline",
      ti: null,
      error: null,
      reason: null,
      dagRun: { dagId: "reports", runId: "manual__1" },
      deadline: { id: "dl-1", deadlineTime: new Date("2026-12-16T11:00:00Z") },
    });
  });

  it("fails when no alert calls a function with that name", async () => {
    seen.length = 0;

    const { ok, logs } = await run(withAlert(), deadlineRequest("page"));

    expect(ok).toBe(false);
    expect(seen).toEqual([]);
    expect(errorFields(logs, "Cannot run the callbacks")).toEqual([
      expect.objectContaining({
        error: 'Dag "reports" has no deadline alert that calls a function named "page"',
        path: "page",
      }),
    ]);
  });

  it("fails when the Dag has no deadline alerts", async () => {
    const { ok } = await run(dagWith({}), deadlineRequest("escalate"));

    expect(ok).toBe(false);
  });
});

describe("the client of a callback", () => {
  it("reads Variables, Connections and XComs through the supervisor", async () => {
    const { logs } = fakeLogs();
    const { comm, request } = fakeComm({ type: "VariableResult", key: "ops", value: "#ops" });
    let variable: string | null = null;
    const dag = dagWith({
      onFailureCallback: async () => {
        variable = await getClient().getVariable("ops");
      },
    });

    const ok = await runCallbackRequest(
      dagRequest("failed"),
      new Bundle(dag),
      comm,
      logs,
      logs,
      new AbortController().signal,
    );

    expect(ok).toBe(true);
    expect(variable).toBe("#ops");
    expect(request).toHaveBeenCalledWith({ type: "GetVariable", key: "ops" }, {});
  });

  it("reads an XCom of the Dag run of the request", async () => {
    const dag = dagWith({
      onFailureCallback: async () => {
        await getClient().getXCom({ taskId: "extract" });
      },
    });

    const { ok, sent } = await run(dag, dagRequest("failed"), {
      reply: { type: "XComResult", key: "return_value", value: 7 },
    });

    expect(ok).toBe(true);
    expect(sent.mock.calls[0]?.[0]).toMatchObject({
      type: "GetXCom",
      dag_id: "reports",
      run_id: "manual__1",
      task_id: "extract",
    });
  });

  it("throws CallbackClientError for what the supervisor does not serve, without a request", async () => {
    const errors: unknown[] = [];
    const attempt = async (call: () => unknown) => {
      try {
        await call();
        errors.push(null);
      } catch (err) {
        errors.push(err);
      }
    };
    const dag = dagWith({
      onFailureCallback: async () => {
        const client = getClient();
        await attempt(() => client.setXCom({ key: "k", value: 1 }));
        await attempt(() => client.setVariable("k", "v"));
        await attempt(() => client.deleteVariable("k"));
        await attempt(() => client.setDagRunNote("note"));
        await attempt(() => client.getPreviousSuccessfulDagRun());
        await attempt(() => client.taskStateStore.get("k"));
        await attempt(() => client.taskStateStore.set("k", "v"));
        await attempt(() => client.inletEvents({ name: "orders" } as never));
        await attempt(() => client.assetStateStore({ name: "orders" } as never));
      },
    });

    const { ok, sent } = await run(dag, dagRequest("failed"));

    expect(ok).toBe(true);
    expect(sent).not.toHaveBeenCalled();
    expect(errors).toHaveLength(9);
    for (const err of errors) expect(err).toBeInstanceOf(CallbackClientError);
    expect((errors[0] as CallbackClientError).call).toBe("setXCom()");
    expect((errors[0] as CallbackClientError).message).toContain(
      "can read Variables, Connections and XComs",
    );
  });

  it("points to the CallbackContext when a callback asks for the task context", async () => {
    let message = "";
    const dag = dagWith({
      onFailureCallback: () => {
        try {
          getContext();
        } catch (err) {
          message = (err as Error).message;
        }
      },
    });

    await run(dag, dagRequest("failed"));

    expect(message).toBe(
      "getContext() is not available in a callback that runs outside a task's own run. " +
        "Read the CallbackContext the callback is given",
    );
  });

  it("is out of scope once the callbacks end", async () => {
    await run(dagWith({ onFailureCallback: () => undefined }), dagRequest("failed"));

    expect(() => getClient()).toThrow(/^getClient\(\) is only available inside a task handler/);
  });
});

describe("the callbacks of a task's own run", () => {
  const dagRun = { dagId: "reports", runId: "manual__1" };
  const ctx = {
    ti: { taskId: "load", mapIndex: 3, tryNumber: 2, dagId: "reports", runId: "manual__1", dagRun },
    dagRun,
  } as unknown as TaskContext;

  it("builds a task context that holds the run in ti and the error of a failure", () => {
    const context = buildTaskCallbackContext(ctx, "the upstream is down");

    expect(context).toEqual({
      source: "task",
      ti: {
        taskId: "load",
        mapIndex: 3,
        tryNumber: 2,
        dagId: "reports",
        runId: "manual__1",
        dagRun,
      },
      dagRun: null,
      error: "the upstream is down",
      reason: null,
      deadline: null,
    });
    expect(Object.isFrozen(context)).toBe(true);
    expect(Object.isFrozen(context.ti)).toBe(true);
  });

  it("runs the functions in order, gives them the client, and counts the ones that throw", async () => {
    const { logs, mock } = fakeLogs();
    const client = { marker: "client" } as unknown as ReturnType<typeof getClient>;
    const seen: unknown[] = [];

    const result = await runCallbackFunctions(
      [
        async function first(given) {
          seen.push(["first", given.source, getClient()]);
        },
        function second() {
          throw new Error("second broke");
        },
        function third() {
          seen.push("third");
        },
      ],
      {
        context: buildTaskCallbackContext(ctx, null),
        client,
        logs,
        signal: new AbortController().signal,
        fields: { task_id: "load" },
      },
    );

    expect(result).toEqual({ failed: 1, aborted: false });
    expect(seen).toEqual([["first", "task", client], "third"]);
    expect(mock.error).toHaveBeenCalledExactlyOnceWith(
      "Callback failed",
      expect.objectContaining({ task_id: "load", callback: "second", error: "second broke" }),
    );
  });

  it("reports that the signal stopped the run, and runs no function after it", async () => {
    const { logs } = fakeLogs();
    const controller = new AbortController();
    controller.abort();
    const ran = vi.fn();

    const result = await runCallbackFunctions([ran], {
      context: buildTaskCallbackContext(ctx, null),
      client: {} as never,
      logs,
      signal: controller.signal,
      fields: {},
    });

    expect(result).toEqual({ failed: 0, aborted: true });
    expect(ran).not.toHaveBeenCalled();
  });
});
