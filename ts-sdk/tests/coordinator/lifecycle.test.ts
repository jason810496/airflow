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
import { RescheduleSignal, SensorTimeoutError } from "../../src/sdk/signals.js";
import { SkipError } from "../../src/sdk/skip.js";
import { getClient, getContext, type TaskContext } from "../../src/sdk/task.js";

interface HostOptions {
  readonly shouldRetry?: boolean;
  readonly doXcomPush?: boolean;
  readonly executionTimeout?: number;
  readonly argBindings?: unknown[];
  /** The `next_method` and `next_kwargs` the task starts with, which only a deferral sets. */
  readonly nextMethod?: string;
  readonly nextKwargs?: Record<string, unknown>;
  readonly setXCom?: () => Promise<void>;
  /** What the supervisor's sidecar answers a mapped instance, which makes the host one. */
  readonly sidecarReply?: unknown;
  /** What the supervisor's sidecar renders a request to. Defaults to the values as they are. */
  readonly render?: (values: Record<string, unknown>) => Promise<Record<string, unknown>>;
  /** The output of an upstream task, by task id. */
  readonly upstream?: Record<string, unknown>;
}

function literal(name: string, value: unknown) {
  return { name, kind: "literal", value };
}

function xcom(name: string, taskId: string) {
  return { name, kind: "xcom", task_id: taskId };
}

function makeHost(options: HostOptions = {}) {
  const setXCom = vi.fn(options.setXCom ?? (async () => undefined));
  const info = vi.fn();
  const error = vi.fn();
  const stop = new AbortController();
  const timeout = createExecutionTimeout(
    { execution_timeout: options.executionTimeout },
    stop.signal,
    async () => true,
  );
  const ctx = { ti: { taskId: "t" }, signal: timeout.signal } as TaskContext;
  const resolveArgBindings = vi.fn(async () => options.sidecarReply);
  const renderTemplateFields = vi.fn(options.render ?? (async (values) => values));
  const getXComEntry = vi.fn(async ({ taskId }: { taskId?: string }) => ({
    found: true,
    value: options.upstream?.[taskId ?? ""] ?? null,
  }));
  const client = {
    setXCom,
    resolveArgBindings,
    renderTemplateFields,
    getXComEntry,
  } as unknown as CoordinatorClient;
  const details = {
    ti: { id: "ti-1", task_id: "t" },
    ti_context: {
      should_retry: options.shouldRetry ?? false,
      ...(options.argBindings && { arg_bindings: options.argBindings }),
      ...(options.nextMethod !== undefined && { next_method: options.nextMethod }),
      ...(options.nextKwargs && { next_kwargs: options.nextKwargs }),
    },
  } as unknown as StartupDetails;
  const host: LifecycleHost = {
    details,
    scope: { ctx, client },
    client,
    logs: { info, error } as unknown as LogChannel,
    timeout,
    doXcomPush: options.doXcomPush ?? true,
    ...(options.sidecarReply !== undefined && {
      mapped: { serializedDag: () => ({ tasks: [] }), record: undefined },
    }),
  };
  return {
    host,
    setXCom,
    info,
    error,
    ctx,
    client,
    stop,
    resolveArgBindings,
    renderTemplateFields,
  };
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

  describe("a provider operator's arguments", () => {
    const params = {
      region: { name: "region_name", required: true },
      since: { name: "since", format: "date-time" as const },
      bucketName: { name: "bucket_name" },
    };
    const className = "ReadOperator";
    class Capture extends BaseOperator<Record<string, unknown>, void> {
      seen: Record<string, unknown> | undefined;
      execute(args: Record<string, unknown>): void {
        this.seen = { ...args };
      }
    }

    it("reads each argument under the TypeScript name the params give its Python name", async () => {
      const { host } = makeHost();
      const operator = new Capture();

      await runLifecycle(host, operator, {
        params,
        provider: {
          className,
          kwargs: [literal("region_name", "a"), literal("bucket_name", "b")] as never,
        },
      });

      expect(operator.seen).toEqual({ region: "a", bucketName: "b" });
    });

    it("binds the provider's arguments in place of arg_bindings", async () => {
      const { host } = makeHost({ argBindings: [literal("region_name", "stale")] });
      const operator = new Capture();

      await runLifecycle(host, operator, {
        params,
        provider: { className, kwargs: [literal("region_name", "fresh")] as never },
      });

      expect(operator.seen).toEqual({ region: "fresh" });
    });

    it("pulls an argument that takes the output of an upstream task", async () => {
      const { host } = makeHost({ upstream: { listing: "s3://bucket" } });
      const operator = new Capture();

      await runLifecycle(host, operator, {
        params,
        provider: { className, kwargs: [xcom("region_name", "listing")] as never },
      });

      expect(operator.seen).toEqual({ region: "s3://bucket" });
    });

    it("hands an argument of format date-time over as a Date", async () => {
      const { host } = makeHost();
      const operator = new Capture();

      await runLifecycle(host, operator, {
        params,
        provider: {
          className,
          kwargs: [
            literal("region_name", "a"),
            literal("since", "2026-12-01T08:30:00.250Z"),
          ] as never,
        },
      });

      expect(operator.seen?.["since"]).toEqual(new Date("2026-12-01T08:30:00.250Z"));
    });

    it("reads a date-time that an upstream task produced too", async () => {
      const { host } = makeHost({ upstream: { clock: "2026-12-01T08:30:00+02:00" } });
      const operator = new Capture();

      await runLifecycle(host, operator, {
        params,
        provider: {
          className,
          kwargs: [literal("region_name", "a"), xcom("since", "clock")] as never,
        },
      });

      expect(operator.seen?.["since"]).toEqual(new Date("2026-12-01T06:30:00Z"));
    });

    it("fails without a retry when a date-time argument is not one", async () => {
      const { host, error } = makeHost({ shouldRetry: true });
      const operator = new Capture();

      const outcome = await runLifecycle(host, operator, {
        params,
        provider: {
          className,
          kwargs: [literal("region_name", "a"), literal("since", "yesterday")] as never,
        },
      });

      expect(operator.seen).toBeUndefined();
      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
      expect(error).toHaveBeenCalledWith(
        "Cannot bind this task's call arguments",
        expect.objectContaining({
          error: 'Argument "since" takes a date-time, but was given "yesterday"',
        }),
      );
    });

    it("fails without a retry when the call names an argument the operator does not take", async () => {
      const { host, error } = makeHost({ shouldRetry: true });
      const operator = new Capture();

      const outcome = await runLifecycle(host, operator, {
        params,
        provider: {
          className,
          kwargs: [literal("region_name", "a"), literal("zone", "eu")] as never,
        },
      });

      expect(operator.seen).toBeUndefined();
      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
      expect(error).toHaveBeenCalledWith(
        "Cannot bind this task's call arguments",
        expect.objectContaining({
          error:
            'Argument "zone" is not a parameter of ReadOperator; it takes region_name, since, bucket_name',
        }),
      );
    });

    it("fails before the operator runs when a required argument was not passed", async () => {
      const { host } = makeHost();
      const operator = new Capture();

      const outcome = await runLifecycle(host, operator, {
        params,
        provider: { className, kwargs: [literal("bucket_name", "b")] as never },
      });

      expect(operator.seen).toBeUndefined();
      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("renders a template field under its Python name and puts it back under the TypeScript one", async () => {
      const { host, renderTemplateFields } = makeHost({
        render: async () => ({ bucket_name: "bucket-r1" }),
      });
      const operator = new Capture();

      await runLifecycle(host, operator, {
        params,
        templateFields: ["bucket_name"],
        provider: {
          className,
          kwargs: [
            literal("region_name", "a"),
            literal("bucket_name", "bucket-{{ run_id }}"),
          ] as never,
        },
      });

      expect(renderTemplateFields).toHaveBeenCalledWith({ bucket_name: "bucket-{{ run_id }}" });
      expect(operator.seen).toEqual({ region: "a", bucketName: "bucket-r1" });
    });

    it("hands an operator with no arguments an empty object", async () => {
      const { host } = makeHost();
      const operator = new Capture();

      await runLifecycle(host, operator, { params: {}, provider: { className, kwargs: [] } });

      expect(operator.seen).toEqual({});
    });
  });

  describe("template fields", () => {
    const params = {
      message: { name: "message" },
      bashCommand: { name: "bash_command" },
      tag: { name: "tag" },
    };
    const templateFields = ["message", "bash_command"];

    /** Records the hooks it ran and the arguments `preExecute` and `execute` saw. */
    class Seen extends BaseOperator<Record<string, unknown>, string> {
      readonly calls: string[] = [];
      preExecuteArgs: Record<string, unknown> | undefined;
      executeArgs: Record<string, unknown> | undefined;

      preExecute(args: Record<string, unknown>): void {
        this.calls.push("preExecute");
        this.preExecuteArgs = { ...args };
      }

      execute(args: Record<string, unknown>): string {
        this.calls.push("execute");
        this.executeArgs = { ...args };
        return "done";
      }
    }

    it("renders a templated argument once, before preExecute, and hands every hook the rendered value", async () => {
      const operator = new Seen();
      const { host, renderTemplateFields } = makeHost({
        argBindings: [literal("message", "run={{ run_id }}")],
        render: async (values) => {
          operator.calls.push("render");
          return { message: `rendered ${String(values["message"])}` };
        },
      });

      await runLifecycle(host, operator, { params, templateFields });

      expect(renderTemplateFields).toHaveBeenCalledTimes(1);
      expect(renderTemplateFields).toHaveBeenCalledWith({ message: "run={{ run_id }}" });
      expect(operator.calls).toEqual(["render", "preExecute", "execute"]);
      expect(operator.preExecuteArgs).toEqual({ message: "rendered run={{ run_id }}" });
      expect(operator.executeArgs).toEqual({ message: "rendered run={{ run_id }}" });
    });

    it("sends an argument under its Python name and puts the result back under the TypeScript one", async () => {
      const { host, renderTemplateFields } = makeHost({
        argBindings: [literal("bash_command", "echo {{ ds }}")],
        render: async () => ({ bash_command: "echo 2026-12-15" }),
      });
      const operator = new Seen();

      await runLifecycle(host, operator, { params, templateFields });

      expect(renderTemplateFields).toHaveBeenCalledWith({ bash_command: "echo {{ ds }}" });
      expect(operator.executeArgs).toEqual({ bashCommand: "echo 2026-12-15" });
    });

    it("sends every templated argument in one request", async () => {
      const { host, renderTemplateFields } = makeHost({
        argBindings: [literal("message", "{{ run_id }}"), literal("bash_command", "{{ ds }}")],
        render: async () => ({ message: "r1", bash_command: "d1" }),
      });
      const operator = new Seen();

      await runLifecycle(host, operator, { params, templateFields });

      expect(renderTemplateFields).toHaveBeenCalledTimes(1);
      expect(renderTemplateFields).toHaveBeenCalledWith({
        message: "{{ run_id }}",
        bash_command: "{{ ds }}",
      });
      expect(operator.executeArgs).toEqual({ message: "r1", bashCommand: "d1" });
    });

    it("sends neither an argument that is not a template field nor an upstream task's output", async () => {
      const { host, renderTemplateFields } = makeHost({
        argBindings: [
          literal("message", "{{ run_id }}"),
          literal("tag", "{{ ds }}"),
          xcom("bash_command", "produce"),
        ],
        upstream: { produce: "{{ not_rendered }}" },
        render: async () => ({ message: "r1" }),
      });
      const operator = new Seen();

      await runLifecycle(host, operator, { params, templateFields });

      expect(renderTemplateFields).toHaveBeenCalledWith({ message: "{{ run_id }}" });
      expect(operator.executeArgs).toEqual({
        message: "r1",
        tag: "{{ ds }}",
        bashCommand: "{{ not_rendered }}",
      });
    });

    it("sends the strings of an array or an object, and puts the rendered one back", async () => {
      const value = { cmd: ["echo", "{{ ds }}"], env: { RUN: "{{ run_id }}", retries: 2 } };
      const rendered = { cmd: ["echo", "2026-12-15"], env: { RUN: "r1", retries: 2 } };
      const { host, renderTemplateFields } = makeHost({
        argBindings: [literal("message", value)],
        render: async () => ({ message: rendered }),
      });
      const operator = new Seen();

      await runLifecycle(host, operator, { params, templateFields });

      expect(renderTemplateFields).toHaveBeenCalledWith({ message: value });
      expect(operator.executeArgs).toEqual({ message: rendered });
    });

    it("sends no request when no value can hold a template", async () => {
      const { host, renderTemplateFields, info } = makeHost({
        argBindings: [literal("message", 7), literal("bash_command", [1, true, null, { n: 2 }])],
      });
      const operator = new Seen();

      await runLifecycle(host, operator, { params, templateFields });

      expect(renderTemplateFields).not.toHaveBeenCalled();
      expect(operator.executeArgs).toEqual({ message: 7, bashCommand: [1, true, null, { n: 2 }] });
      expect(info.mock.calls.map(([, fields]) => fields.step)).not.toContain("render");
    });

    it("leaves a value alone that is not plain JSON", async () => {
      const path = {
        __classname__: "airflow.sdk.io.path.ObjectStoragePath",
        __version__: 1,
        __data__: { path: "s3://aws_default@demo/a.json", conn_id: "aws_default", kwargs: {} },
      };
      const { host, renderTemplateFields } = makeHost({
        argBindings: [literal("message", ["{{ ds }}", path])],
      });
      const operator = new Seen();

      await runLifecycle(host, operator, { params, templateFields });

      expect(renderTemplateFields).not.toHaveBeenCalled();
    });

    it("sends no request for an operator that declares no template fields", async () => {
      const { host, renderTemplateFields } = makeHost({
        argBindings: [literal("message", "{{ run_id }}")],
      });
      const operator = new Seen();

      await runLifecycle(host, operator, { params });
      await runLifecycle(host, new Seen(), { params, templateFields: [] });

      expect(renderTemplateFields).not.toHaveBeenCalled();
      expect(operator.executeArgs).toEqual({ message: "{{ run_id }}" });
    });

    it("sends no request for a task function", async () => {
      const { host, renderTemplateFields } = makeHost({
        argBindings: [literal("message", "{{ run_id }}")],
      });
      let seen: unknown;

      await runLifecycle(
        host,
        new TaskOperator((args: { message: string }) => {
          seen = args.message;
        }),
        { templateFields },
      );

      expect(renderTemplateFields).not.toHaveBeenCalled();
      expect(seen).toBe("{{ run_id }}");
    });

    it("fails the task with the supervisor's message, without running any hook", async () => {
      const message =
        "Template field 'message' failed to render: UndefinedError: 'nope' is undefined";
      const { host, error, setXCom } = makeHost({
        argBindings: [literal("message", "{{ nope.missing }}")],
        render: async () => {
          throw new Error(message);
        },
      });
      const operator = new Seen();

      const outcome = await runLifecycle(host, operator, { params, templateFields });

      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
      expect(operator.calls).toEqual([]);
      expect(setXCom).not.toHaveBeenCalled();
      expect(error).toHaveBeenCalledWith(
        "Task failed",
        expect.objectContaining({ error: message }),
      );
    });

    it("retries the task when a render fails and Airflow allows a retry", async () => {
      const { host } = makeHost({
        shouldRetry: true,
        argBindings: [literal("message", "{{ nope.missing }}")],
        render: async () => {
          throw new Error("render failed");
        },
      });

      expect(await runLifecycle(host, new Seen(), { params, templateFields })).toMatchObject({
        type: "RetryTask",
        retry_reason: "render failed",
      });
    });

    it("fails the task when the supervisor leaves out a field it was asked to render", async () => {
      const { host, error } = makeHost({
        argBindings: [literal("message", "{{ run_id }}")],
        render: async () => ({}),
      });
      const operator = new Seen();

      const outcome = await runLifecycle(host, operator, { params, templateFields });

      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
      expect(operator.calls).toEqual([]);
      expect(error).toHaveBeenCalledWith(
        "Task failed",
        expect.objectContaining({
          error: 'The supervisor did not render the template field "message"',
        }),
      );
    });

    it("logs the render step with the fields it sends, between bind and preExecute", async () => {
      const { host, info } = makeHost({
        argBindings: [literal("message", "{{ run_id }}"), literal("bash_command", "{{ ds }}")],
      });

      await runLifecycle(host, new Seen(), { params, templateFields });

      expect(info.mock.calls.map(([, fields]) => fields.step)).toEqual([
        "bind",
        "render",
        "preExecute",
        "execute",
        "push",
      ]);
      expect(info).toHaveBeenCalledWith("Operator step", {
        task_id: "t",
        step: "render",
        fields: ["message", "bash_command"],
      });
    });

    it("renders outside the execution timeout", async () => {
      const { host } = makeHost({
        executionTimeout: 0.02,
        argBindings: [literal("message", "{{ run_id }}")],
        render: async (values) => {
          await sleep(60);
          return values;
        },
      });
      const operator = new Seen();

      const outcome = await runLifecycle(host, operator, { params, templateFields });

      expect(outcome).toMatchObject({ type: "SucceedTask" });
      expect(operator.calls).toEqual(["preExecute", "execute"]);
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

  describe("onKill", () => {
    /** Waits until its signal aborts, then fails, as work that honours the signal does. */
    function untilAborted(signal: AbortSignal): Promise<never> {
      return new Promise((_, reject) => {
        const stopped = () => reject(new Error("stopped"));
        if (signal.aborted) stopped();
        else signal.addEventListener("abort", stopped, { once: true });
      });
    }

    /** Starts a job in `execute`, and cancels it in `onKill`. */
    class Cancelling extends BaseOperator<void, string> {
      jobId: string | undefined;
      killed: { jobId: string | undefined; aborted: boolean }[] = [];
      killGate: Promise<void> = Promise.resolve();
      preGate: Promise<never> | undefined;

      async preExecute(): Promise<void> {
        if (this.preGate) await this.preGate;
      }

      async execute(): Promise<string> {
        this.jobId = "job-1";
        return untilAborted(getContext().signal);
      }

      async onKill(): Promise<void> {
        this.killed.push({ jobId: this.jobId, aborted: getContext().signal.aborted });
        await this.killGate;
      }
    }

    it("runs once, after the signal aborted, and sees what execute stored on the instance", async () => {
      const { host, stop } = makeHost();
      const operator = new Cancelling();

      const running = runLifecycle(host, operator);
      await sleep(5);
      stop.abort(new Error("Task aborted by SIGTERM"));
      const outcome = await running;

      expect(operator.killed).toEqual([{ jobId: "job-1", aborted: true }]);
      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("holds the response back until onKill settles", async () => {
      const { host, stop } = makeHost();
      const operator = new Cancelling();
      let release = () => {};
      operator.killGate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let settled = false;

      const running = runLifecycle(host, operator).then((outcome) => {
        settled = true;
        return outcome;
      });
      await sleep(5);
      stop.abort();
      await sleep(20);

      expect(operator.killed).toHaveLength(1);
      expect(settled).toBe(false);

      release();
      expect(await running).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("runs when the signal aborts during preExecute", async () => {
      const { host, stop } = makeHost();
      const operator = new Cancelling();
      operator.preGate = untilAborted(host.timeout.signal);

      const outcome = await (async () => {
        const running = runLifecycle(host, operator);
        await sleep(5);
        stop.abort();
        return running;
      })();

      expect(operator.killed).toEqual([{ jobId: undefined, aborted: true }]);
      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("runs at once when the signal was already aborted", async () => {
      const { host, stop } = makeHost();
      stop.abort();
      const operator = new Cancelling();

      await runLifecycle(host, operator);

      expect(operator.killed).toHaveLength(1);
    });

    it("runs when the execution timeout passes, and the task still fails with the timeout", async () => {
      const { host, error } = makeHost({ executionTimeout: 0.03 });
      const operator = new Cancelling();

      const outcome = await runLifecycle(host, operator);

      expect(operator.killed).toEqual([{ jobId: "job-1", aborted: true }]);
      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
      expect(error).toHaveBeenCalledWith(
        "Task timed out",
        expect.objectContaining({ error: "Task timed out after 0.03 seconds" }),
      );
    });

    it("runs once when a stop follows the timeout", async () => {
      const { host, stop } = makeHost({ executionTimeout: 0.02 });
      class Slow extends Cancelling {
        override async execute(): Promise<string> {
          this.jobId = "job-1";
          await sleep(80);
          return "late";
        }
      }
      const operator = new Slow();

      const running = runLifecycle(host, operator);
      await sleep(40);
      stop.abort();
      await running;

      expect(operator.killed).toHaveLength(1);
    });

    it("lets onKill read the context and use the client", async () => {
      const { host, stop, ctx, client } = makeHost();
      let seen: [unknown, unknown] | undefined;
      class Looking extends BaseOperator<void, string> {
        execute(): Promise<string> {
          return untilAborted(getContext().signal);
        }
        async onKill(): Promise<void> {
          await sleep(1);
          seen = [getContext(), getClient()];
        }
      }

      const running = runLifecycle(host, new Looking());
      await sleep(5);
      stop.abort();
      await running;

      expect(seen?.[0]).toBe(ctx);
      expect(seen?.[1]).toBe(client);
    });

    it("logs the step", async () => {
      const { host, stop, info } = makeHost();

      const running = runLifecycle(host, new Cancelling());
      await sleep(5);
      stop.abort();
      await running;

      expect(info).toHaveBeenCalledWith("Operator step", { task_id: "t", step: "onKill" });
    });

    it.each([
      ["rejects", async () => Promise.reject(new Error("cleanup broke"))],
      [
        "throws",
        () => {
          throw new Error("cleanup broke");
        },
      ],
    ])("logs an onKill that %s and keeps how the task ended", async (_, onKill) => {
      const { host, stop, error } = makeHost();
      class Breaking extends BaseOperator<void, string> {
        execute(): Promise<string> {
          return untilAborted(getContext().signal);
        }
        onKill = onKill;
      }

      const running = runLifecycle(host, new Breaking());
      await sleep(5);
      stop.abort();
      const outcome = await running;

      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
      expect(error).toHaveBeenCalledWith(
        "onKill failed",
        expect.objectContaining({ task_id: "t", error: "cleanup broke" }),
      );
      expect(error).toHaveBeenCalledWith(
        "Task failed",
        expect.objectContaining({ error: "stopped" }),
      );
    });

    it("does not run when the task finishes without an abort", async () => {
      const { host, stop } = makeHost();
      const onKill = vi.fn();
      class Quick extends BaseOperator<void, string> {
        execute(): string {
          return "ok";
        }
        onKill = onKill;
      }

      const outcome = await runLifecycle(host, new Quick());
      stop.abort();

      expect(outcome).toMatchObject({ type: "SucceedTask" });
      expect(onKill).not.toHaveBeenCalled();
    });

    it("does not run when execute fails on its own", async () => {
      const { host } = makeHost();
      const onKill = vi.fn();
      class Failing extends BaseOperator<void, string> {
        execute(): string {
          throw new Error("plain failure");
        }
        onKill = onKill;
      }

      await runLifecycle(host, new Failing());

      expect(onKill).not.toHaveBeenCalled();
    });

    it("leaves a task with no onKill alone when it is stopped", async () => {
      const { host, stop, info } = makeHost();
      const operator = new TaskOperator(() => untilAborted(getContext().signal));

      const running = runLifecycle(host, operator);
      await sleep(5);
      stop.abort();

      expect(await running).toMatchObject({ type: "TaskState", state: "failed" });
      expect(info.mock.calls.map(([, fields]) => fields.step)).not.toContain("onKill");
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

describe("a task that starts with a next_method", () => {
  it.each(["execute_complete", "resume_me"])(
    "fails %s without retry and runs none of the task",
    async (nextMethod) => {
      const { host, setXCom, error, resolveArgBindings } = makeHost({
        shouldRetry: true,
        nextMethod,
        nextKwargs: { event: { ok: true } },
        argBindings: [literal("n", 1)],
      });
      const calls: string[] = [];

      const outcome = await runLifecycle(host, new Recording(calls));

      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
      expect(calls).toEqual([]);
      expect(resolveArgBindings).not.toHaveBeenCalled();
      expect(setXCom).not.toHaveBeenCalled();
      expect(error).toHaveBeenCalledWith("Task cannot resume a deferral", {
        task_id: "t",
        next_method: nextMethod,
        error: `Task cannot resume with next_method "${nextMethod}"`,
      });
    },
  );

  it("does not call a task function", async () => {
    const { host } = makeHost({ shouldRetry: true, nextMethod: "resume_me" });
    const fn = vi.fn(async () => "ran");

    const outcome = await runLifecycle(host, new TaskOperator(fn));

    expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
    expect(fn).not.toHaveBeenCalled();
  });

  it("reports Airflow's reason when it could not resume the task", async () => {
    const { host, error } = makeHost({
      shouldRetry: true,
      nextMethod: "__fail__",
      nextKwargs: { error: "Trigger timeout", traceback: ["Traceback", "TimeoutError"] },
    });
    const calls: string[] = [];

    const outcome = await runLifecycle(host, new Recording(calls));

    expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
    expect(calls).toEqual([]);
    expect(error).toHaveBeenCalledWith("Task could not be resumed:\nTraceback\nTimeoutError");
    expect(error).toHaveBeenCalledWith("Task cannot resume a deferral", {
      task_id: "t",
      next_method: "__fail__",
      error: "Trigger timeout",
    });
  });

  it("runs a task that has no next_method as usual", async () => {
    const { host } = makeHost({ shouldRetry: true });
    const calls: string[] = [];

    const outcome = await runLifecycle(host, new Recording(calls));

    expect(outcome).toMatchObject({ type: "SucceedTask" });
    expect(calls).toEqual(["preExecute", "execute", "postExecute"]);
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
    expect(operator.onKill).toBeUndefined();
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

describe("a task that ends before it has run to the end", () => {
  const SKIPPED = { type: "TaskState", state: "skipped" };

  it.each(["preExecute", "execute", "postExecute"] as const)(
    "skips the task on a SkipError from %s, with no retry and no XCom",
    async (hook) => {
      const { host, setXCom, info } = makeHost({ shouldRetry: true });
      const operator = new Recording([], "done", hook);
      const failing = vi.spyOn(operator, hook).mockImplementation(() => {
        throw new SkipError("not today");
      });

      const outcome = await runLifecycle(host, operator);

      expect(failing).toHaveBeenCalledOnce();
      expect(outcome).toMatchObject(SKIPPED);
      expect(outcome).toHaveProperty("end_date");
      expect(setXCom).not.toHaveBeenCalled();
      expect(info).toHaveBeenCalledWith("Skipping this task instance", {
        task_id: "t",
        reason: "not today",
      });
    },
  );

  describe("a task that asks Airflow to run it again", () => {
    const RUN_AT = new Date("2026-10-09T00:05:00Z");

    it.each([
      ["preExecute", ["preExecute"]],
      ["execute", ["preExecute", "execute"]],
    ] as const)(
      "reschedules on a RescheduleSignal from %s, with no later hook, no retry and no XCom",
      async (hook, expected) => {
        const { host, setXCom, info, error } = makeHost({ shouldRetry: true });
        const calls: string[] = [];
        const operator = new Recording(calls);
        vi.spyOn(operator, hook).mockImplementation(() => {
          calls.push(hook);
          throw new RescheduleSignal(RUN_AT);
        });

        const outcome = await runLifecycle(host, operator);

        expect(calls).toEqual(expected);
        expect(outcome).toMatchObject({
          type: "RescheduleTask",
          state: "up_for_reschedule",
          reschedule_date: "2026-10-09T00:05:00.000Z",
        });
        expect(outcome).toHaveProperty("end_date");
        expect(setXCom).not.toHaveBeenCalled();
        expect(error).not.toHaveBeenCalled();
        expect(info).toHaveBeenCalledWith("Sensor not done, rescheduling", {
          task_id: "t",
          reschedule_date: "2026-10-09T00:05:00.000Z",
        });
      },
    );

    it("reschedules a task function that throws the signal", async () => {
      const { host, setXCom } = makeHost();

      const outcome = await runLifecycle(
        host,
        new TaskOperator(async () => {
          throw new RescheduleSignal(RUN_AT);
        }),
      );

      expect(outcome).toMatchObject({ type: "RescheduleTask" });
      expect(setXCom).not.toHaveBeenCalled();
    });

    it("fails a SensorTimeoutError without retry, though the task has retries left", async () => {
      const { host, setXCom, error } = makeHost({ shouldRetry: true });

      const outcome = await runLifecycle(
        host,
        new TaskOperator(async () => {
          throw new SensorTimeoutError("waited 8 seconds");
        }),
      );

      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
      expect(setXCom).not.toHaveBeenCalled();
      expect(error).toHaveBeenCalledWith("Sensor timed out", {
        task_id: "t",
        error: "waited 8 seconds",
      });
    });

    it("still retries any other error", async () => {
      const { host } = makeHost({ shouldRetry: true });

      const outcome = await runLifecycle(
        host,
        new TaskOperator(async () => {
          throw new Error("boom");
        }),
      );

      expect(outcome).toMatchObject({ type: "RetryTask" });
    });
  });

  describe("when the sidecar cannot resolve a mapped instance", () => {
    const failed = (outcome: string) => ({
      type: "ArgBindingsFailed",
      outcome,
      error: "no row at this index",
    });

    it("skips it, without running the operator", async () => {
      const { host, setXCom } = makeHost({
        argBindings: [{ name: "row", kind: "param" }],
        sidecarReply: failed("skip"),
        shouldRetry: true,
      });
      const calls: string[] = [];

      const outcome = await runLifecycle(host, new Recording(calls));

      expect(outcome).toMatchObject(SKIPPED);
      expect(calls).toEqual([]);
      expect(setXCom).not.toHaveBeenCalled();
    });

    it("fails it for retry when it has tries left", async () => {
      const { host, error } = makeHost({
        argBindings: [{ name: "row", kind: "param" }],
        sidecarReply: failed("fail"),
        shouldRetry: true,
      });
      const calls: string[] = [];

      const outcome = await runLifecycle(host, new Recording(calls));

      expect(outcome).toMatchObject({
        type: "RetryTask",
        retry_reason: "Failed to resolve the task's arguments: no row at this index",
      });
      expect(calls).toEqual([]);
      expect(error).toHaveBeenCalledWith(
        "Cannot bind this task's call arguments",
        expect.objectContaining({ task_id: "t" }),
      );
    });

    it("fails it for good when it has no tries left", async () => {
      const { host } = makeHost({
        argBindings: [{ name: "row", kind: "param" }],
        sidecarReply: failed("fail"),
      });

      expect(await runLifecycle(host, new Recording([]))).toMatchObject({
        type: "TaskState",
        state: "failed",
      });
    });

    it("fails it for good even with tries left when a retry would resolve the same way", async () => {
      const { host } = makeHost({
        argBindings: [{ name: "row", kind: "param" }],
        sidecarReply: failed("fail_without_retry"),
        shouldRetry: true,
      });

      expect(await runLifecycle(host, new Recording([]))).toMatchObject({
        type: "TaskState",
        state: "failed",
      });
    });

    it("hands the operator what the sidecar resolved", async () => {
      const { host, resolveArgBindings } = makeHost({
        argBindings: [{ name: "n", kind: "param" }],
        sidecarReply: {
          type: "ArgBindingsResult",
          bindings: [{ name: "n", kind: "literal", value: 7 }],
        },
      });
      Recording.received = [];

      await runLifecycle(host, new Recording([]));

      expect(resolveArgBindings).toHaveBeenCalledOnce();
      expect({ ...(Recording.received[0] as object) }).toEqual({ n: 7 });
    });
  });
});
