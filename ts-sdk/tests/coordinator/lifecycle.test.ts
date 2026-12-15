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

import { setTimeout as sleep } from "node:timers/promises";

import { describe, expect, it, vi } from "vitest";

import type { CoordinatorClient } from "../../src/coordinator/client.js";
import { createExecutionTimeout } from "../../src/coordinator/execution-timeout.js";
import {
  buildFailureResponse,
  buildSucceedTask,
  runLifecycle,
  TaskOperator,
  type LifecycleHost,
} from "../../src/coordinator/lifecycle.js";
import type { LogChannel } from "../../src/coordinator/log-channel.js";
import type { StartupDetails } from "../../src/coordinator/protocol.js";
import { BaseOperator } from "../../src/sdk/base-operator.js";
import { getClient, getContext, type TaskContext } from "../../src/sdk/task.js";

interface HostOptions {
  readonly shouldRetry?: boolean;
  readonly doXcomPush?: boolean;
  readonly executionTimeout?: number;
  readonly argBindings?: unknown[];
  readonly setXCom?: () => Promise<void>;
}

function makeHost(options: HostOptions = {}) {
  const setXCom = vi.fn(options.setXCom ?? (async () => undefined));
  const info = vi.fn();
  const error = vi.fn();
  const ctx = { ti: { taskId: "t" }, signal: new AbortController().signal } as TaskContext;
  const client = { setXCom } as unknown as CoordinatorClient;
  const details = {
    ti: { id: "ti-1", task_id: "t" },
    ti_context: {
      should_retry: options.shouldRetry ?? false,
      ...(options.argBindings && { arg_bindings: options.argBindings }),
    },
  } as unknown as StartupDetails;
  const host: LifecycleHost = {
    details,
    scope: { ctx, client },
    client,
    logs: { info, error } as unknown as LogChannel,
    timeout: createExecutionTimeout(
      { execution_timeout: options.executionTimeout },
      ctx.signal,
      async () => true,
    ),
    doXcomPush: options.doXcomPush ?? true,
  };
  return { host, setXCom, info, error, ctx, client };
}

/** An operator that records the hooks it ran, in order, in `calls`. */
class Recording extends BaseOperator<{ n: number }, unknown> {
  static instances = 0;
  static received: object[] = [];

  constructor(
    private readonly calls: string[],
    private readonly result: unknown = "done",
    private readonly failingHook?: "preExecute" | "execute" | "postExecute",
  ) {
    super();
    Recording.instances += 1;
  }

  preExecute(args: { n: number }): void {
    this.calls.push("preExecute");
    Recording.received.push(args);
    if (this.failingHook === "preExecute") throw new Error("preExecute failed");
  }

  execute(args: { n: number }): unknown {
    this.calls.push("execute");
    Recording.received.push(args);
    if (this.failingHook === "execute") throw new Error("execute failed");
    return this.result;
  }

  postExecute(args: { n: number }): void {
    this.calls.push("postExecute");
    Recording.received.push(args);
    if (this.failingHook === "postExecute") throw new Error("postExecute failed");
  }
}

describe("runLifecycle", () => {
  it("runs preExecute, execute and postExecute in order, then pushes the result", async () => {
    const { host, setXCom } = makeHost();
    const calls: string[] = [];
    setXCom.mockImplementation(async () => {
      calls.push("push");
    });
    Recording.received = [];

    const outcome = await runLifecycle(host, new Recording(calls, { total: 3 }));

    expect(calls).toEqual(["preExecute", "execute", "postExecute", "push"]);
    expect(outcome).toMatchObject({ type: "SucceedTask", task_outlets: [], outlet_events: [] });
    expect(setXCom).toHaveBeenCalledWith({ key: "return_value", value: { total: 3 } });
  });

  it("hands every hook the same arguments object and postExecute no result", async () => {
    const { host } = makeHost();
    Recording.received = [];
    const operator = new Recording([]);
    const postExecute = vi.spyOn(operator, "postExecute");

    await runLifecycle(host, operator);

    expect(Recording.received).toHaveLength(3);
    expect(Recording.received[1]).toBe(Recording.received[0]);
    expect(Recording.received[2]).toBe(Recording.received[0]);
    expect(postExecute.mock.calls[0]).toHaveLength(1);
  });

  it("uses the one operator instance it is given for the whole run", async () => {
    const { host } = makeHost();
    Recording.instances = 0;
    const operator = new Recording([]);

    await runLifecycle(host, operator);

    expect(Recording.instances).toBe(1);
  });

  it.each([
    ["preExecute", ["preExecute"]],
    ["execute", ["preExecute", "execute"]],
    ["postExecute", ["preExecute", "execute", "postExecute"]],
  ] as const)("fails the task and pushes no XCom when %s throws", async (failingHook, expected) => {
    const { host, setXCom, error } = makeHost();
    const calls: string[] = [];

    const outcome = await runLifecycle(host, new Recording(calls, "result", failingHook));

    expect(calls).toEqual(expected);
    expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
    expect(setXCom).not.toHaveBeenCalled();
    expect(error).toHaveBeenCalledWith(
      "Task failed",
      expect.objectContaining({ task_id: "t", error: `${failingHook} failed` }),
    );
  });

  it.each(["preExecute", "execute", "postExecute"] as const)(
    "hands the task back for retry when %s throws and Airflow allows a retry",
    async (failingHook) => {
      const { host, setXCom } = makeHost({ shouldRetry: true });

      const outcome = await runLifecycle(host, new Recording([], "result", failingHook));

      expect(outcome).toMatchObject({ type: "RetryTask" });
      expect(setXCom).not.toHaveBeenCalled();
    },
  );

  it.each([undefined, null])("pushes no XCom when the result is %s", async (result) => {
    const { host, setXCom } = makeHost();

    const outcome = await runLifecycle(host, new TaskOperator(() => result));

    expect(outcome).toMatchObject({ type: "SucceedTask" });
    expect(setXCom).not.toHaveBeenCalled();
  });

  it.each([0, "", false])("pushes %j, which is a value", async (result) => {
    const { host, setXCom } = makeHost();

    await runLifecycle(host, new Recording([], result));

    expect(setXCom).toHaveBeenCalledWith({ key: "return_value", value: result });
  });

  it("pushes no XCom when the task does not push its return value", async () => {
    const { host, setXCom } = makeHost({ doXcomPush: false });

    const outcome = await runLifecycle(host, new Recording([], "result"));

    expect(outcome).toMatchObject({ type: "SucceedTask" });
    expect(setXCom).not.toHaveBeenCalled();
  });

  it("fails the task when the push fails", async () => {
    const { host } = makeHost({
      setXCom: async () => {
        throw new Error("push rejected");
      },
    });

    expect(await runLifecycle(host, new Recording([], "result"))).toMatchObject({
      type: "TaskState",
      state: "failed",
    });
  });

  it("fails before the operator runs when the arguments cannot be bound", async () => {
    const { host, error } = makeHost({
      argBindings: [{ name: "totals", kind: "unknown_kind" }],
    });
    const calls: string[] = [];

    const outcome = await runLifecycle(host, new Recording(calls));

    expect(calls).toEqual([]);
    expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
    expect(error).toHaveBeenCalledWith(
      "Cannot bind this task's call arguments",
      expect.objectContaining({ task_id: "t" }),
    );
  });

  it("binds the arguments under the names the operator renamed", async () => {
    const { host } = makeHost({
      argBindings: [{ name: "run_label", kind: "literal", value: "nightly" }],
    });
    let seen: unknown;
    const operator = new TaskOperator((args: { label: string }) => {
      seen = args.label;
    });

    await runLifecycle(host, operator, { argNames: new Map([["label", "run_label"]]) });

    expect(seen).toBe("nightly");
  });

  describe("an operator class's arguments", () => {
    const params = {
      bashCommand: { name: "bash_command", required: true },
      env: { name: "env" },
    };
    class Capture extends BaseOperator<object, void> {
      seen: object | undefined;
      execute(args: object): void {
        this.seen = args;
      }
    }

    it("hands execute an object of the declared arguments that the call passed", async () => {
      const { host } = makeHost({
        argBindings: [
          { name: "bash_command", kind: "literal", value: "echo hi" },
          { name: "other", kind: "literal", value: 1 },
        ],
      });
      const operator = new Capture();

      await runLifecycle(host, operator, { params });

      expect(operator.seen).toEqual({ bashCommand: "echo hi" });
      expect(operator.seen).not.toHaveProperty("env");
    });

    it("fails before the operator runs when a required argument was not passed", async () => {
      const { host, error } = makeHost({
        argBindings: [{ name: "env", kind: "literal", value: {} }],
      });
      const operator = new Capture();

      const outcome = await runLifecycle(host, operator, { params });

      expect(operator.seen).toBeUndefined();
      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
      expect(error).toHaveBeenCalledWith(
        "Cannot bind this task's call arguments",
        expect.objectContaining({
          error:
            'Required argument "bashCommand" (Python "bash_command") was not passed to this task',
        }),
      );
    });

    it("hands a task function the bound arguments as they are, with no params declared", async () => {
      const { host } = makeHost({
        argBindings: [{ name: "bash_command", kind: "literal", value: "echo hi" }],
      });
      let seen: unknown;

      await runLifecycle(
        host,
        new TaskOperator((args: { bashCommand: string }) => {
          seen = args.bashCommand;
        }),
      );

      expect(seen).toBe("echo hi");
    });
  });

  it("logs the steps it runs", async () => {
    const { host, info } = makeHost();

    await runLifecycle(host, new Recording([], "result"));

    expect(info.mock.calls.map(([event, fields]) => [event, fields.step])).toEqual([
      ["Operator step", "bind"],
      ["Operator step", "preExecute"],
      ["Operator step", "execute"],
      ["Operator step", "postExecute"],
      ["Operator step", "push"],
    ]);
  });

  it("skips the hooks an operator does not have", async () => {
    const { host, info } = makeHost();

    await runLifecycle(host, new TaskOperator(() => null));

    expect(info.mock.calls.map(([, fields]) => fields.step)).toEqual(["bind", "execute"]);
  });

  describe("execution timeout", () => {
    it("fails a task whose execute ignores the signal and runs past the timeout", async () => {
      const { host, setXCom, error } = makeHost({ executionTimeout: 0.02 });

      const outcome = await runLifecycle(
        host,
        new TaskOperator(async () => {
          await sleep(120);
          return "late";
        }),
      );

      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
      expect(host.timeout.timedOut).toBe(true);
      expect(setXCom).not.toHaveBeenCalled();
      expect(error).toHaveBeenCalledWith(
        "Task timed out",
        expect.objectContaining({ error: "Task timed out after 0.02 seconds" }),
      );
    });

    it("does not run postExecute after a timeout", async () => {
      const { host } = makeHost({ executionTimeout: 0.02 });
      const postExecute = vi.fn();
      class Slow extends BaseOperator<void, string> {
        async execute(): Promise<string> {
          await sleep(120);
          return "late";
        }
        postExecute = postExecute;
      }

      await runLifecycle(host, new Slow());

      expect(postExecute).not.toHaveBeenCalled();
    });

    it("leaves preExecute and postExecute outside the timeout", async () => {
      const { host, setXCom } = makeHost({ executionTimeout: 0.05 });
      class SlowHooks extends BaseOperator<void, string> {
        async preExecute(): Promise<void> {
          await sleep(120);
        }
        execute(): string {
          return "ok";
        }
        async postExecute(): Promise<void> {
          await sleep(120);
        }
      }

      const outcome = await runLifecycle(host, new SlowHooks());

      expect(outcome).toMatchObject({ type: "SucceedTask" });
      expect(host.timeout.timedOut).toBe(false);
      expect(setXCom).toHaveBeenCalledWith({ key: "return_value", value: "ok" });
    });
  });

  describe("task scope", () => {
    it("lets every hook read getContext() and getClient()", async () => {
      const { host, ctx, client } = makeHost();
      const seen: [string, unknown, unknown][] = [];
      const look = (hook: string) => seen.push([hook, getContext(), getClient()]);
      class Scoped extends BaseOperator<void, string> {
        preExecute(): void {
          look("preExecute");
        }
        async execute(): Promise<string> {
          await sleep(1);
          look("execute");
          return "ok";
        }
        postExecute(): void {
          look("postExecute");
        }
      }

      await runLifecycle(host, new Scoped());

      expect(seen.map(([hook]) => hook)).toEqual(["preExecute", "execute", "postExecute"]);
      for (const [, seenCtx, seenClient] of seen) {
        expect(seenCtx).toBe(ctx);
        expect(seenClient).toBe(client);
      }
    });
  });
});

describe("TaskOperator", () => {
  it("calls its function with the arguments and returns what it returns", async () => {
    const fn = vi.fn(async ({ a }: { a: number }) => a + 1);

    expect(await new TaskOperator(fn).execute({ a: 1 })).toBe(2);
    expect(fn).toHaveBeenCalledWith({ a: 1 });
  });

  it("has no hooks", () => {
    const operator = new TaskOperator(() => 1);

    expect(operator.preExecute).toBeUndefined();
    expect(operator.postExecute).toBeUndefined();
  });
});

describe("buildSucceedTask", () => {
  it("lists no outlets or outlet events, which the API rejects as null", () => {
    expect(buildSucceedTask()).toEqual({
      type: "SucceedTask",
      end_date: expect.any(String),
      task_outlets: [],
      outlet_events: [],
    });
  });

  it("carries a loop decision when one is given", () => {
    const decision = { stop: true, reason: "done" };

    expect(buildSucceedTask({ loopDecision: decision })).toMatchObject({ loop_decision: decision });
  });
});

describe("buildFailureResponse", () => {
  const details = (shouldRetry: boolean) =>
    ({ ti_context: { should_retry: shouldRetry } }) as unknown as StartupDetails;

  it("asks for a retry when Airflow allows one, with the reason cut to 500 characters", () => {
    expect(buildFailureResponse(details(true), "x".repeat(600))).toMatchObject({
      type: "RetryTask",
      retry_reason: "x".repeat(500),
    });
  });

  it("fails the task when it must not retry or has no tries left", () => {
    expect(buildFailureResponse(details(true), "no", { retry: false })).toMatchObject({
      type: "TaskState",
      state: "failed",
    });
    expect(buildFailureResponse(details(false), "no")).toMatchObject({
      type: "TaskState",
      state: "failed",
    });
  });
});
