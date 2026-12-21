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

// Pure-Node integration test for the coordinator runtime.
//
// Stands up a minimal in-process "supervisor" (TCP server +
// length-prefixed msgpack frame codec) that mirrors what Airflow's
// real `BaseCoordinator._runtime_subprocess_entrypoint` does, then
// drives the runtime through task success, task failure, retry, abort signaling,
// task-time RPCs, missing handlers, and parse-mode responses.
//
// No Python, no Airflow install, but exercises the same wire format
// the real coordinator speaks.

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createServer, Socket as NetSocket, type Server, type Socket } from "node:net";
import { encode, decode } from "@msgpack/msgpack";
import {
  COORDINATOR_RESPONSE_TIMEOUT_MS,
  startCoordinator,
} from "../../src/coordinator/runtime.js";
import { CommChannel } from "../../src/coordinator/comm-channel.js";
import { setTimeout as sleep } from "node:timers/promises";
import { BaseOperator } from "../../src/sdk/base-operator.js";
import { Asset, AssetAlias } from "../../src/sdk/assets.js";
import { Dag } from "../../src/sdk/dag.js";
import { retryPolicyRef } from "../../src/sdk/python.js";
import { FailTaskError, RetryDecision, RetryPolicy, RetryRule } from "../../src/sdk/retry.js";
import { brandOperator, type Operator } from "../../src/sdk/operator.js";
import { defineProviderOperator } from "../../src/sdk/operator-task.js";
import { triggerDagRun } from "../../src/sdk/trigger-dag-run.js";
import { approval, hitl } from "../../src/hitl/index.js";
import { Bundle } from "../../src/sdk/bundle.js";
import { withArgNames } from "../../src/sdk/arg-names.js";
import { TaskHandler } from "../../src/sdk/task-handler.js";
import { BaseSensor } from "../../src/sdk/sensor.js";
import type { PokeResult } from "../../src/sdk/sensor-settings.js";
import {
  getClient,
  getContext,
  getSensorRunState,
  TaskTimeoutError,
  type TaskContext,
} from "../../src/sdk/task.js";
import { getLoop, type LoopContext } from "../../src/sdk/loop.js";
import { RescheduleSignal, SensorTimeoutError } from "../../src/sdk/signals.js";
import { SkipError } from "../../src/sdk/skip.js";
import type { XComSequence } from "../../src/sdk/xcom-sequence.js";
import { LazyXComSequence } from "../../src/coordinator/xcom-sequence.js";
import { SERIALIZATION_VERSION } from "../../src/generated/dag-schema-fields.js";

/** The arguments `py_dag.bound`'s Python call site passes, as its handler
 *  spells them. Folding absorbs the snake_case on the wire. */
interface BoundTransformArgs {
  regionCode: string;
  threshold: number;
  dryRun: boolean;
}

// The bundle the runtime dispatches through. startCoordinator() is driven
// directly rather than through bundle.serve(), so these tests can supply mock
// socket addresses. Both authoring kinds are registered in one call, since the
// runtime dispatches through one lookup regardless of which put a task there.
//
// Rebuilt per test: dispatching reads the bundle, which finalizes every native
// Dag in it against further tasks, so one Dag cannot collect a task per test.
let testDag: Dag;
let otherDag: Dag;
let bundle: Bundle;

beforeEach(() => {
  testDag = new Dag("test_dag");
  otherDag = new Dag("other_dag");
  bundle = new Bundle(testDag, otherDag);
});

interface MockResult {
  firstResponse: { id: number; body: unknown; isResponse: boolean } | null;
  logRecords: Record<string, unknown>[];
  runtimeRequests: { type: string; body: Record<string, unknown> }[];
  /** The `TaskStarted` messages, which every task of a Dag definition sends first. */
  taskStarted: Record<string, unknown>[];
  /** Codes the runtime ended the process with, in place of `process.exit`. */
  exitCodes: number[];
}

/** Callback used by `driveSupervisor` to answer runtime-initiated
 *  requests. Return `{ body, error? }` to reply with that arity-3
 *  frame, or `null` to ignore the request (the runtime will hang
 *  waiting for a response, which is only useful for negative tests). */
type Responder = (
  msgType: string,
  body: Record<string, unknown>,
) => { body: unknown; error?: unknown } | null;

function frameBytes(id: number, body: unknown, isResponse: boolean, error?: unknown): Buffer {
  const arr = isResponse ? [id, body, error ?? null] : [id, body];
  const payload = Buffer.from(encode(arr));
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length, 0);
  return Buffer.concat([header, payload]);
}

function readFrames(buf: Buffer): {
  frames: { id: number; body: unknown; arity: number }[];
  rest: Buffer;
} {
  const out: { id: number; body: unknown; arity: number }[] = [];
  let rest: Buffer = buf;
  while (rest.length >= 4) {
    const len = rest.readUInt32BE(0);
    if (rest.length < 4 + len) break;
    const payload = rest.subarray(4, 4 + len);
    const arr = decode(Buffer.from(payload)) as unknown[];
    out.push({ id: arr[0] as number, body: arr[1], arity: arr.length });
    rest = Buffer.from(rest.subarray(4 + len));
  }
  return { frames: out, rest };
}

function makeStartupDetails(
  taskId: string,
  dagId = "test_dag",
  runId = "r1",
  tiContext: Record<string, unknown> = {},
): unknown {
  return {
    type: "StartupDetails",
    ti: {
      id: "ti-1",
      dag_version_id: "dag-version-1",
      task_id: taskId,
      dag_id: dagId,
      run_id: runId,
      try_number: 1,
      map_index: -1,
      hostname: "test-host",
      queue: "default",
    },
    dag_rel_path: "test.py",
    bundle_info: { name: "test", version: null },
    start_date: "2026-04-23T00:00:00Z",
    ti_context: {
      max_tries: 0,
      ...tiContext,
      dag_run: {
        dag_id: dagId,
        run_id: runId,
        run_after: "2026-04-23T00:00:00Z",
        run_type: "manual",
        ...(tiContext["dag_run"] as Record<string, unknown> | undefined),
      },
    },
    sentry_integration: "",
  };
}

async function listen(): Promise<{ server: Server; port: number }> {
  return new Promise((resolve) => {
    const server = createServer();
    server.listen(0, "127.0.0.1", () => {
      const port = (server.address() as { port: number }).port;
      resolve({ server, port });
    });
  });
}

async function acceptOne(server: Server): Promise<Socket> {
  return new Promise((resolve) => server.once("connection", resolve));
}

function xcomKey(body: Record<string, unknown>): string {
  return [body["dag_id"], body["run_id"], body["task_id"], body["key"]].join("|");
}

function isFrameWithBodyType(chunk: unknown, type: string): boolean {
  if (!Buffer.isBuffer(chunk)) return false;
  try {
    return readFrames(chunk).frames.some((f) => {
      const body = f.body as Record<string, unknown> | null;
      return body?.["type"] === type;
    });
  } catch {
    return false;
  }
}

/** The bodies of the runtime's requests of one type, in the order it sent them. */
function requestsOf(result: MockResult, type: string): Record<string, unknown>[] {
  return result.runtimeRequests.filter((r) => r.type === type).map((r) => r.body);
}

/**
 * The task is handed back for retry. The error's text is in the task log, and not in
 * `retry_reason`, which only a retry policy's decision sets.
 */
function expectRetryWithoutReason(result: MockResult, error: string): void {
  expect(result.firstResponse!.body).toMatchObject({ type: "RetryTask" });
  expect(result.firstResponse!.body).not.toHaveProperty("retry_reason");
  expect(result.logRecords.some((record) => record["error"] === error)).toBe(true);
}

async function driveSupervisor(initialFrame: unknown, responder?: Responder): Promise<MockResult> {
  const comm = await listen();
  const logs = await listen();

  const commAccept = acceptOne(comm.server);
  const logsAccept = acceptOne(logs.server);

  const exitCodes: number[] = [];
  const runtimeDone = startCoordinator(bundle, {
    commAddr: `127.0.0.1:${comm.port}`,
    logsAddr: `127.0.0.1:${logs.port}`,
    argv: [],
    exitProcess: (code): never => {
      exitCodes.push(code);
      throw new Error(`exit ${code}`);
    },
  }).catch((err: unknown) => {
    // The stubbed exit, which ends the run as the real one ends the process.
    if (exitCodes.length === 0) throw err;
  });

  const [commSock, logsSock] = await Promise.all([commAccept, logsAccept]);

  // Send the kickoff frame as a _ResponseFrame (arity 3), matching what
  // Airflow's `_send_startup_details` actually emits on the wire.
  commSock.write(frameBytes(0, initialFrame, true));

  let firstResponse: MockResult["firstResponse"] = null;
  const runtimeRequests: MockResult["runtimeRequests"] = [];
  const taskStarted: Record<string, unknown>[] = [];
  const logChunks: Buffer[] = [];
  let commBuf: Buffer = Buffer.from(new Uint8Array(0));

  commSock.on("data", (chunk: Buffer) => {
    commBuf = Buffer.from(Buffer.concat([commBuf, chunk]));
    const taken = readFrames(commBuf);
    commBuf = taken.rest;
    for (const f of taken.frames) {
      if (f.arity === 2) {
        // Runtime-initiated request (mid-task RPC). Forward to the
        // responder; reply on the same id with an arity-3 frame.
        const body = (f.body ?? {}) as Record<string, unknown>;
        const msgType = String(body["type"] ?? "");
        if (msgType === "TaskStarted") taskStarted.push(body);
        else runtimeRequests.push({ type: msgType, body });
        const reply = responder?.(msgType, body) ??
          // Default: ack any request with an empty body so the
          // runtime never hangs on auto-generated RPCs (e.g. the
          // return_value XCom push).
          { body: null };
        commSock.write(frameBytes(f.id, reply.body, true, reply.error));
        continue;
      }
      // Arity-3: a response from the runtime. The terminal frame
      // (SucceedTask / TaskState) lands here.
      if (firstResponse === null) {
        firstResponse = { id: f.id, body: f.body, isResponse: true };
      }
    }
  });
  logsSock.on("data", (chunk: Buffer) => logChunks.push(chunk));

  // Wait for the runtime to finish AND for the comm socket to deliver
  // its final bytes (FIN signals that all preceding frames are flushed).
  const commSocketEnded = new Promise<void>((resolve) => commSock.on("end", () => resolve()));
  await Promise.all([runtimeDone, commSocketEnded]);

  comm.server.close();
  logs.server.close();

  const lines = Buffer.concat(logChunks).toString("utf8").split("\n").filter(Boolean);
  const logRecords = lines.map((l) => JSON.parse(l) as Record<string, unknown>);

  return { firstResponse, logRecords, runtimeRequests, taskStarted, exitCodes };
}

describe("coordinator runtime integration", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("closes the log socket when the comm connection fails during startup", async () => {
    const logs = await listen();
    const comm = await listen();

    const logsSockPromise = acceptOne(logs.server);
    const commSockPromise = acceptOne(comm.server);
    const runtimeDone = startCoordinator(bundle, {
      commAddr: `127.0.0.1:${comm.port}`,
      logsAddr: `127.0.0.1:${logs.port}`,
      argv: [],
    });
    const [logsSock, commSock] = await Promise.all([logsSockPromise, commSockPromise]);
    const logsSockEnded = new Promise<void>((resolve) => logsSock.on("end", () => resolve()));
    logsSock.resume();

    commSock.write(Buffer.from([0, 0, 0, 1, 0x2a]));
    await expect(runtimeDone).rejects.toThrow(/array frame/);
    await logsSockEnded;
    commSock.destroy();
    logs.server.close();
    comm.server.close();
  });

  it("dispatches StartupDetails to a registered handler and emits SucceedTask", async () => {
    let observedCtx: unknown = null;
    testDag.task("say_hello", async () => {
      observedCtx = getContext();
      return "ok";
    })();

    const result = await driveSupervisor(makeStartupDetails("say_hello"));

    expect(result.firstResponse).not.toBeNull();
    expect(result.firstResponse!.body).toMatchObject({
      type: "SucceedTask",
      task_outlets: [],
      outlet_events: [],
    });
    expect(observedCtx).toMatchObject({
      ti: {
        taskId: "say_hello",
        dagId: "test_dag",
        runId: "r1",
        tryNumber: 1,
        mapIndex: -1,
      },
      dagRun: {
        dagId: "test_dag",
        runId: "r1",
        logicalDate: null,
        dataIntervalStart: null,
        dataIntervalEnd: null,
        runAfter: new Date("2026-04-23T00:00:00Z"),
        runType: "manual",
        conf: {},
      },
    });
    expect(result.logRecords.some((r) => r["event"] === "[ts-sdk.runtime] Task succeeded")).toBe(
      true,
    );

    // Logger names should be hierarchical (`ts-sdk.<subsystem>`) so the
    // Python supervisor's ConsoleRenderer prints them as a distinct
    // `[name]` column, not hardcoded to "task" (which collides with
    // user task logs).
    const loggers = new Set(result.logRecords.map((r) => r["logger"]));
    expect(loggers.has("ts-sdk.runtime")).toBe(true);
    for (const l of loggers) {
      expect(l).toMatch(/^ts-sdk(\.|$)/);
    }
  });

  it("hands a handler the Dag run conf", async () => {
    let observedConf: unknown = null;
    testDag.task("read_conf", async () => {
      observedConf = getContext<{ date: string; regions: string[] }>().dagRun.conf;
    })();

    const conf = { date: "2026-01-01", regions: ["eu", "us"] };
    const result = await driveSupervisor(
      makeStartupDetails("read_conf", "test_dag", "r1", { dag_run: { conf } }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedConf).toEqual(conf);
  });

  it("hands a handler the Dag run's runAfter and runType", async () => {
    let observedCtx: unknown = null;
    testDag.task("read_run_after", async () => {
      observedCtx = getContext();
    })();

    const result = await driveSupervisor(
      makeStartupDetails("read_run_after", "test_dag", "r1", {
        dag_run: { run_after: "2026-01-02T03:04:05Z", run_type: "scheduled" },
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedCtx).toMatchObject({
      dagRun: { runAfter: new Date("2026-01-02T03:04:05Z"), runType: "scheduled" },
    });
  });

  it("hands a handler the task instance and the Dag run's own fields", async () => {
    let observedCtx: TaskContext | null = null;
    testDag.task("read_ti", async () => {
      observedCtx = getContext();
    })();

    const result = await driveSupervisor(
      makeStartupDetails("read_ti", "test_dag", "r7", {
        max_tries: 2,
        dag_run: { clear_number: 1, partition_key: "eu", triggering_user_name: "jason" },
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    const ctx = observedCtx as TaskContext | null;
    expect(ctx?.ti).toMatchObject({
      taskId: "read_ti",
      dagId: "test_dag",
      runId: "r7",
      mapIndex: -1,
      tryNumber: 1,
      maxTries: 2,
      startDate: new Date("2026-04-23T00:00:00Z"),
    });
    expect(ctx?.dagRun).toBe(ctx?.ti.dagRun);
    expect(ctx?.dagRun).toMatchObject({
      clearNumber: 1,
      partitionKey: "eu",
      triggeringUserName: "jason",
    });
  });

  it("hands a handler an empty conf when the Dag run has none", async () => {
    let observedConf: unknown = undefined;
    testDag.task("read_null_conf", async () => {
      observedConf = getContext().dagRun.conf;
    })();

    const result = await driveSupervisor(
      makeStartupDetails("read_null_conf", "test_dag", "r1", { dag_run: { conf: null } }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedConf).toEqual({});
  });

  it("hands a handler the Dag run dates", async () => {
    let observedCtx: unknown = null;
    testDag.task("read_dates", async () => {
      observedCtx = getContext();
    })();

    const result = await driveSupervisor(
      makeStartupDetails("read_dates", "test_dag", "r1", {
        dag_run: {
          logical_date: "2026-01-02T00:00:00Z",
          data_interval_start: "2026-01-01T00:00:00Z",
          data_interval_end: "2026-01-02T00:00:00Z",
        },
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedCtx).toMatchObject({
      dagRun: {
        logicalDate: new Date("2026-01-02T00:00:00Z"),
        dataIntervalStart: new Date("2026-01-01T00:00:00Z"),
        dataIntervalEnd: new Date("2026-01-02T00:00:00Z"),
      },
    });
  });

  it("logs and drops a Dag run date it cannot parse", async () => {
    let observedCtx: unknown = null;
    testDag.task("read_bad_date", async () => {
      observedCtx = getContext();
    })();

    const result = await driveSupervisor(
      makeStartupDetails("read_bad_date", "test_dag", "r1", {
        dag_run: { logical_date: "not-a-date" },
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedCtx).toMatchObject({ dagRun: { logicalDate: null } });
    expect(
      result.logRecords.some(
        (r) =>
          r["event"] === "[ts-sdk.runtime] Ignoring unparsable date-time in run context" &&
          r["value"] === "not-a-date",
      ),
    ).toBe(true);
  });

  it("times out when the terminal task response cannot be written", async () => {
    vi.useFakeTimers();
    const originalWrite = NetSocket.prototype.write;
    let stalledTerminalWrite: (() => void) | null = null;

    vi.spyOn(NetSocket.prototype, "write").mockImplementation(function (
      this: NetSocket,
      ...args: Parameters<NetSocket["write"]>
    ): boolean {
      if (isFrameWithBodyType(args[0], "SucceedTask")) {
        stalledTerminalWrite?.();
        return true;
      }
      return Reflect.apply(originalWrite, this, args) as boolean;
    });

    const comm = await listen();
    const logs = await listen();
    const commAccept = acceptOne(comm.server);
    const logsAccept = acceptOne(logs.server);

    testDag.task("terminal_timeout", async () => undefined)();
    const runtimeDone = startCoordinator(bundle, {
      commAddr: `127.0.0.1:${comm.port}`,
      logsAddr: `127.0.0.1:${logs.port}`,
      argv: [],
    });
    const assertion = expect(runtimeDone).rejects.toThrow(
      `Timed out sending response after ${COORDINATOR_RESPONSE_TIMEOUT_MS} ms`,
    );

    const [commSock, logsSock] = await Promise.all([commAccept, logsAccept]);
    logsSock.resume();
    try {
      const stalled = new Promise<void>((resolve) => {
        stalledTerminalWrite = resolve;
      });
      let heard: Buffer = Buffer.alloc(0);
      commSock.on("data", (chunk: Buffer) => {
        const taken = readFrames(Buffer.concat([heard, chunk]));
        heard = taken.rest;
        for (const frame of taken.frames) {
          if (frame.arity === 2) commSock.write(frameBytes(frame.id, null, true));
        }
      });
      commSock.write(frameBytes(0, makeStartupDetails("terminal_timeout"), true));
      await stalled;
      await vi.advanceTimersByTimeAsync(COORDINATOR_RESPONSE_TIMEOUT_MS);

      await assertion;
    } finally {
      commSock.destroy();
      logsSock.destroy();
      comm.server.close();
      logs.server.close();
    }
  });

  it("returns TaskState=failed when the handler throws", async () => {
    testDag.task("boom", async () => {
      throw new Error("boom");
    })();

    const result = await driveSupervisor(makeStartupDetails("boom"));

    expect(result.firstResponse!.body).toMatchObject({
      type: "TaskState",
      state: "failed",
    });
  });

  it("returns RetryTask when the handler throws and Airflow says the failure is retryable", async () => {
    testDag.task("boom_retry", async () => {
      throw new Error("boom");
    })();

    const result = await driveSupervisor(
      makeStartupDetails("boom_retry", "test_dag", "r1", {
        should_retry: true,
        max_tries: 3,
      }),
    );

    expectRetryWithoutReason(result, "boom");
  });

  it.each([
    [undefined, "undefined"],
    [null, "null"],
    ["disk full", "disk full"],
    [{ message: "quota exceeded", code: 429 }, "quota exceeded"],
    [{ message: 429 }, "[object Object]"],
  ])("returns RetryTask when the handler throws %s", async (thrown, reason) => {
    testDag.task("throws_non_error", async () => {
      throw thrown;
    })();

    const result = await driveSupervisor(
      makeStartupDetails("throws_non_error", "test_dag", "r1", { should_retry: true }),
    );

    expectRetryWithoutReason(result, reason);
  });

  it("dispatches to a task handler registered for a Python-owned Dag", async () => {
    // The mixed-language path: no Dag object exists for `py_dag` on this side,
    // only a handler bound to its dag_id and task_id.
    let observedCtx: unknown = null;
    bundle.register(
      new TaskHandler("py_dag", "transform", async () => {
        observedCtx = getContext();
        return "transformed";
      }),
    );

    const result = await driveSupervisor(makeStartupDetails("transform", "py_dag"));

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedCtx).toMatchObject({ ti: { dagId: "py_dag", taskId: "transform" } });
    const setXComReqs = result.runtimeRequests.filter((r) => r.type === "SetXCom");
    expect(setXComReqs[0]!.body).toMatchObject({
      key: "return_value",
      value: "transformed",
      dag_id: "py_dag",
      task_id: "transform",
    });
  });

  it("keeps two Dags' same-named tasks apart when dispatching", async () => {
    // Registration keys on the pair, and so must dispatch: the runtime is
    // handed dag_id and task_id together and must not answer from the wrong one.
    bundle.register(
      new TaskHandler("pair_dag_a", "shared", async () => "from a"),
      new TaskHandler("pair_dag_b", "shared", async () => "from b"),
    );

    for (const [dagId, expected] of [
      ["pair_dag_a", "from a"],
      ["pair_dag_b", "from b"],
    ]) {
      const result = await driveSupervisor(makeStartupDetails("shared", dagId));
      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(result.runtimeRequests.find((r) => r.type === "SetXCom")!.body).toMatchObject({
        value: expected,
        dag_id: dagId,
      });
    }
  });

  it("hands a handler the arguments its Dag's call bound", async () => {
    // End of the folding path through the real wire format: the Python call
    // site's names arrive snake_case and the handler destructures camelCase.
    let observed: unknown = null;
    bundle.register(
      new TaskHandler(
        "py_dag",
        "bound",
        async ({ regionCode, threshold, dryRun }: BoundTransformArgs) => {
          observed = { regionCode, threshold, dryRun };
          return observed;
        },
      ),
    );

    const result = await driveSupervisor(
      makeStartupDetails("bound", "py_dag", "r1", {
        arg_bindings: [
          { name: "region_code", kind: "literal", value: "uk" },
          { name: "threshold", kind: "literal", value: 0.75 },
          { name: "dry_run", kind: "literal", value: false, from_default: true },
        ],
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observed).toEqual({ regionCode: "uk", threshold: 0.75, dryRun: false });
  });

  it("resolves an upstream output its Dag's call passed, before the handler runs", async () => {
    // `summarize(make_totals(), "uk")` on the Python side: the runtime pulls
    // the upstream's return_value itself rather than the handler doing it.
    let observed: unknown = null;
    bundle.register(
      new TaskHandler(
        "py_dag",
        "upstream_bound",
        async ({ totals, regionCode }: { totals: { orders: number }; regionCode: string }) => {
          observed = { totals, regionCode };
          return observed;
        },
      ),
    );

    const responder: Responder = (msgType, body) => {
      if (msgType === "GetXCom") {
        return {
          body: { type: "XComResult", key: body["key"], value: { orders: 12 } },
        };
      }
      if (msgType === "SetXCom") return { body: null };
      return null;
    };

    const result = await driveSupervisor(
      makeStartupDetails("upstream_bound", "py_dag", "r1", {
        arg_bindings: [
          { name: "totals", kind: "xcom", task_id: "make_totals" },
          { name: "region_code", kind: "literal", value: "uk" },
        ],
      }),
      responder,
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observed).toEqual({ totals: { orders: 12 }, regionCode: "uk" });
    // Pulled under the same key Python `@task` pushes a return value to, and
    // for the upstream the binding named rather than the running task.
    expect(result.runtimeRequests.find((r) => r.type === "GetXCom")!.body).toMatchObject({
      key: "return_value",
      task_id: "make_totals",
      dag_id: "py_dag",
    });
  });

  it("fails the task when an upstream it was called with pushed no output", async () => {
    // An unbound argument reaches the handler as `undefined` and corrupts its
    // output, so this stops the task instead, before it ran.
    let ran = false;
    bundle.register(
      new TaskHandler("py_dag", "missing_upstream", async () => {
        ran = true;
        return "should not run";
      }),
    );

    const responder: Responder = (msgType) =>
      msgType === "GetXCom" ? { body: { type: "ErrorResponse", error: "XCOM_NOT_FOUND" } } : null;

    const result = await driveSupervisor(
      makeStartupDetails("missing_upstream", "py_dag", "r1", {
        arg_bindings: [{ name: "totals", kind: "xcom", task_id: "make_totals" }],
      }),
      responder,
    );

    expect(ran).toBe(false);
    expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    expect(result.runtimeRequests.filter((r) => r.type === "SetXCom")).toHaveLength(0);
    expect(
      result.logRecords.some(
        (r) =>
          r["event"] === "[ts-sdk.runtime] Cannot bind this task's call arguments" &&
          String(r["error"]).includes("pushed no return_value XCom"),
      ),
    ).toBe(true);
  });

  it("honours a handler's explicit renames over folding", async () => {
    // `withArgNames` travels with the handler, so the dispatch site reads it
    // back off the function the bundle holds.
    let observed: unknown = null;
    bundle.register(
      new TaskHandler(
        "py_dag",
        "renamed",
        withArgNames(
          { label: "run_label" },
          async ({ label, regionCode }: { label: string; regionCode: string }) => {
            observed = { label, regionCode };
            return observed;
          },
        ),
      ),
    );

    const result = await driveSupervisor(
      makeStartupDetails("renamed", "py_dag", "r1", {
        arg_bindings: [
          { name: "run_label", kind: "literal", value: "nightly" },
          { name: "region_code", kind: "literal", value: "uk" },
        ],
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    // `label` came from the map, `regionCode` folded as usual.
    expect(observed).toEqual({ label: "nightly", regionCode: "uk" });
  });

  it("fails the task when two of its bound names fold alike", async () => {
    // Reported before the handler runs, so nothing it might have written to
    // XCom is at stake.
    bundle.register(new TaskHandler("py_dag", "ambiguous", async () => "never runs"));

    const result = await driveSupervisor(
      makeStartupDetails("ambiguous", "py_dag", "r1", {
        arg_bindings: [
          { name: "region_code", kind: "literal", value: "uk" },
          { name: "regionCode", kind: "literal", value: "de" },
        ],
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    expect(result.runtimeRequests.filter((r) => r.type === "SetXCom")).toHaveLength(0);
    expect(
      result.logRecords.some(
        (r) =>
          r["event"] === "[ts-sdk.runtime] Cannot bind this task's call arguments" &&
          String(r["error"]).includes('both fold to "regioncode"'),
      ),
    ).toBe(true);
  });

  it("names what a failing task's call bound", async () => {
    // A handler that destructured an argument under a name nothing folds to
    // gets no error of its own, so the failure report carries the names.
    bundle.register(
      new TaskHandler("py_dag", "misnamed", async () => {
        throw new Error("cannot proceed");
      }),
    );

    const result = await driveSupervisor(
      makeStartupDetails("misnamed", "py_dag", "r1", {
        arg_bindings: [{ name: "region_code", kind: "literal", value: "uk" }],
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    expect(
      result.logRecords.some(
        (r) =>
          r["event"] === "[ts-sdk.runtime] Task failed" &&
          JSON.stringify(r["bound_args"]) === JSON.stringify(["region_code"]),
      ),
    ).toBe(true);
  });

  it("aborts the context signal on SIGTERM and reports a thrown task error", async () => {
    let sawAbort = false;
    testDag.task("aborted_then_failed", async () => {
      process.emit("SIGTERM");
      sawAbort = getContext().signal.aborted;
      throw new Error("interrupted");
    })();

    const result = await driveSupervisor(makeStartupDetails("aborted_then_failed"));

    expect(sawAbort).toBe(true);
    expect(result.firstResponse!.body).toMatchObject({
      type: "TaskState",
      state: "failed",
    });
    expect(result.runtimeRequests.filter((r) => r.type === "SetXCom")).toHaveLength(0);
  });

  it("returns RetryTask with the thrown error when a task fails after SIGTERM", async () => {
    let sawAbort = false;
    testDag.task("aborted_then_failed_retry", async () => {
      process.emit("SIGTERM");
      sawAbort = getContext().signal.aborted;
      throw new Error("interrupted");
    })();

    const result = await driveSupervisor(
      makeStartupDetails("aborted_then_failed_retry", "test_dag", "r1", {
        should_retry: true,
        max_tries: 3,
      }),
    );

    expect(sawAbort).toBe(true);
    expectRetryWithoutReason(result, "interrupted");
    expect(result.runtimeRequests.filter((r) => r.type === "SetXCom")).toHaveLength(0);
  });

  it("does not discard a completed task result after SIGTERM", async () => {
    let sawAbort = false;
    testDag.task("completed_after_sigterm", async () => {
      process.emit("SIGTERM");
      sawAbort = getContext().signal.aborted;
      return "completed";
    })();

    const result = await driveSupervisor(makeStartupDetails("completed_after_sigterm"));

    expect(sawAbort).toBe(true);
    expect(result.firstResponse!.body).toMatchObject({
      type: "SucceedTask",
      task_outlets: [],
      outlet_events: [],
    });

    const setXComReqs = result.runtimeRequests.filter((r) => r.type === "SetXCom");
    expect(setXComReqs).toHaveLength(1);
    expect(setXComReqs[0]!.body).toMatchObject({
      key: "return_value",
      value: "completed",
    });
  });

  it("returns TaskState=removed when no handler is registered", async () => {
    const result = await driveSupervisor(makeStartupDetails("missing_task"));

    expect(result.firstResponse!.body).toMatchObject({
      type: "TaskState",
      state: "removed",
    });
  });

  it("exposes a client that round-trips GetVariable / SetXCom / GetXCom", async () => {
    const xcomStore = new Map<string, unknown>();
    let observedGreeting: string | null = "<unset>";

    testDag.task("say_hello_client", async () => {
      // The coordinator-mode handler MUST be able to reach a client.
      const ctx = getContext();
      const client = getClient();

      observedGreeting = await client.getVariable("e6_greeting");
      await client.setXCom({
        key: "echo",
        value: `node says: ${observedGreeting}`,
        dagId: ctx.ti.dagId,
        taskId: ctx.ti.taskId,
        runId: ctx.ti.runId,
      });
      const back = await client.getXCom({
        key: "echo",
        dagId: ctx.ti.dagId,
        taskId: ctx.ti.taskId,
        runId: ctx.ti.runId,
      });
      if (back !== `node says: ${observedGreeting}`) {
        throw new Error(`xcom round-trip mismatch: ${back}`);
      }
    })();

    const responder: Responder = (msgType, body) => {
      if (msgType === "GetVariable") {
        return {
          body: {
            type: "VariableResult",
            key: body["key"],
            value: "hello from airflow",
          },
        };
      }
      if (msgType === "SetXCom") {
        const k = xcomKey(body);
        xcomStore.set(k, body["value"]);
        // Supervisor sends an empty arity-3 frame on success.
        return { body: null };
      }
      if (msgType === "GetXCom") {
        const k = xcomKey(body);
        const value = xcomStore.get(k) ?? null;
        return {
          body: { type: "XComResult", key: body["key"], value },
        };
      }
      return null;
    };

    const result = await driveSupervisor(makeStartupDetails("say_hello_client"), responder);

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedGreeting).toBe("hello from airflow");

    const requestTypes = result.runtimeRequests.map((r) => r.type);
    expect(requestTypes).toEqual(["GetVariable", "SetXCom", "GetXCom"]);

    const setReq = result.runtimeRequests.find((r) => r.type === "SetXCom")!.body;
    expect(setReq).toMatchObject({
      key: "echo",
      value: "node says: hello from airflow",
      dag_id: "test_dag",
      task_id: "say_hello_client",
      run_id: "r1",
    });
  });

  it("binds GetTaskStateStore's ti_id to the startup TaskInstance id, not the dag version id", async () => {
    let observed: unknown = "<unset>";
    testDag.task("state_store_client", async () => {
      observed = await getClient().taskStateStore.get("k");
    })();

    const responder: Responder = (msgType) => {
      if (msgType === "GetTaskStateStore") {
        return { body: { type: "TaskStateStoreResult", value: 1 } };
      }
      return null;
    };

    const result = await driveSupervisor(makeStartupDetails("state_store_client"), responder);

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observed).toBe(1);

    const getReq = result.runtimeRequests.find((r) => r.type === "GetTaskStateStore")!.body;
    expect(getReq).toMatchObject({ ti_id: "ti-1", key: "k" });
    expect(getReq["ti_id"]).not.toBe("dag-version-1");
  });

  it("returns null from getVariable when the supervisor signals NOT_FOUND", async () => {
    let observed: string | null = "<unset>";
    testDag.task("missing_variable", async () => {
      observed = await getClient().getVariable("missing_key");
    })();

    const responder: Responder = (msgType) => {
      if (msgType === "GetVariable") {
        return {
          body: {
            type: "ErrorResponse",
            error: "VARIABLE_NOT_FOUND",
            detail: { key: "missing_key" },
          },
        };
      }
      return null;
    };

    const result = await driveSupervisor(makeStartupDetails("missing_variable"), responder);
    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observed).toBeNull();
  });

  it("looks up handlers by exact Dag and task id", async () => {
    let calledFirstDag = false;
    let calledSecondDag = false;
    testDag.task("shared_task", async () => {
      calledFirstDag = true;
    })();
    otherDag.task("shared_task", async () => {
      calledSecondDag = true;
    })();

    await driveSupervisor(makeStartupDetails("shared_task"));

    expect(calledFirstDag).toBe(true);
    expect(calledSecondDag).toBe(false);
  });

  describe("DagFileParseRequest", () => {
    const parseRequest = {
      type: "DagFileParseRequest",
      file: "/dags/test.mjs",
      bundle_path: "/dags",
    };

    async function parse(): Promise<Record<string, unknown>> {
      const result = await driveSupervisor(parseRequest);
      return result.firstResponse!.body as Record<string, unknown>;
    }

    it("answers with the Dags the bundle declared in TypeScript", async () => {
      testDag.task("extract", async () => undefined)();
      otherDag.task("stage", async () => undefined)();

      const body = await parse();

      expect(body.type).toBe("DagFileParsingResult");
      expect(body.fileloc).toBe("/dags/test.mjs");
      const dags = body.serialized_dags as { data: Record<string, unknown> }[];
      expect(dags.map((entry) => (entry.data.dag as Record<string, unknown>).dag_id)).toEqual([
        "test_dag",
        "other_dag",
      ]);
      expect(dags[0]!.data.__version).toBe(3);
      expect((dags[0]!.data.dag as Record<string, unknown>).relative_fileloc).toBe("test.mjs");
      expect(body.import_errors).toBeUndefined();
    });

    it("runs no handler body while parsing", async () => {
      let ran = false;
      testDag.task("extract", async () => {
        ran = true;
      })();
      otherDag.task("stage", async () => undefined)();

      await parse();

      expect(ran).toBe(false);
    });

    it("answers with nothing when the bundle only binds handlers to Python Dags", async () => {
      // A Python Dag's graph belongs to the Python file that declares it, so a
      // bundle of task handlers has no Dag of its own to serialize.
      bundle = new Bundle(new TaskHandler("py_dag", "transform", async () => undefined));

      const body = await parse();

      expect(body.serialized_dags).toEqual([]);
      expect(body.import_errors).toBeUndefined();
    });

    it("reports an uncalled task as an import error rather than failing the parse", async () => {
      testDag.task("extract", async () => undefined)();
      testDag.task("orphan", async () => undefined);
      otherDag.task("stage", async () => undefined)();

      const body = await parse();

      const dags = body.serialized_dags as { data: Record<string, unknown> }[];
      expect(dags.map((entry) => (entry.data.dag as Record<string, unknown>).dag_id)).toEqual([
        "other_dag",
      ]);
      // Keyed by the bundle-relative path, which is how Airflow ties the row
      // to the file it came from.
      expect(body.import_errors).toEqual({
        "test.mjs": expect.stringContaining('Task "orphan" of Dag "test_dag" is never called'),
      });
    });

    it("merges several failing Dags into the one row Airflow keeps per file", async () => {
      testDag.task("extract", async () => undefined)();
      for (const dagId of ["broken_a", "broken_b"]) {
        const broken = new Dag(dagId, { schedule: "" });
        broken.task("t", async () => undefined)();
        bundle.register(broken);
      }

      const body = await parse();

      const errors = body.import_errors as Record<string, string>;
      expect(Object.keys(errors)).toEqual(["test.mjs"]);
      expect(errors["test.mjs"]).toContain('Dag "broken_a"');
      expect(errors["test.mjs"]).toContain('Dag "broken_b"');
    });

    it("keeps the Dags it can serialize when one of them cannot be", async () => {
      testDag.task("extract", async () => undefined)();
      // An empty schedule is rejected by the serializer, and only that Dag is
      // lost: the rest of the bundle still parses.
      const broken = new Dag("broken_dag", { schedule: "" });
      broken.task("t", async () => undefined)();
      bundle.register(broken);

      const body = await parse();

      const dags = body.serialized_dags as { data: Record<string, unknown> }[];
      expect(dags.map((entry) => (entry.data.dag as Record<string, unknown>).dag_id)).toEqual([
        "test_dag",
        "other_dag",
      ]);
      // One row per file, so the failing Dag is named in the message rather
      // than appended to the key.
      expect(body.import_errors).toEqual({
        "test.mjs": expect.stringContaining(
          'Dag "broken_dag": schedule for Dag "broken_dag" is empty',
        ),
      });
    });
  });

  it("auto-pushes return_value XCom when handler returns a value", async () => {
    testDag.task("pusher", async () => "my-result")();

    const responder: Responder = (msgType, _body) => {
      if (msgType === "SetXCom") return { body: null };
      return null;
    };

    const result = await driveSupervisor(makeStartupDetails("pusher"), responder);

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });

    const setXComReqs = result.runtimeRequests.filter((r) => r.type === "SetXCom");
    expect(setXComReqs).toHaveLength(1);
    expect(setXComReqs[0]!.body).toMatchObject({
      key: "return_value",
      value: "my-result",
    });
  });

  it("does NOT push return_value XCom when handler returns undefined", async () => {
    testDag.task("void_task", async () => {
      // no return value
    })();

    const result = await driveSupervisor(makeStartupDetails("void_task"));

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });

    const setXComReqs = result.runtimeRequests.filter((r) => r.type === "SetXCom");
    expect(setXComReqs).toHaveLength(0);
  });

  it("does NOT push return_value XCom when handler returns null, as Python pushes no None", async () => {
    testDag.task("null_task", async () => null)();

    const result = await driveSupervisor(makeStartupDetails("null_task"));

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(requestsOf(result, "SetXCom")).toEqual([]);
  });

  it.each([0, "", false])("pushes return_value XCom when handler returns %j", async (value) => {
    testDag.task("falsy_task", async () => value)();

    const result = await driveSupervisor(makeStartupDetails("falsy_task"), (msgType) =>
      msgType === "SetXCom" ? { body: null } : null,
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ key: "return_value", value });
  });

  it("logs the lifecycle steps a stub TaskHandler runs", async () => {
    bundle.register(new TaskHandler("py_dag", "stepped", async () => "done"));

    const result = await driveSupervisor(makeStartupDetails("stepped", "py_dag"), (msgType) =>
      msgType === "SetXCom" ? { body: null } : null,
    );

    const steps = result.logRecords
      .filter((r) => r["event"] === "[ts-sdk.runtime] Operator step")
      .map((r) => r["step"]);
    expect(steps).toEqual(["bind", "execute", "push"]);
  });

  describe("a task that starts with a next_method", () => {
    it("fails a task function without retry, though the handler never runs", async () => {
      let ran = false;
      testDag.task("plain", async () => {
        ran = true;
        return "ran";
      })();

      const result = await driveSupervisor(
        makeStartupDetails("plain", "test_dag", "r1", {
          should_retry: true,
          next_method: "resume_me",
          next_kwargs: {},
        }),
      );

      expect(ran).toBe(false);
      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(result.runtimeRequests).toEqual([]);
      expect(
        result.logRecords.some(
          (r) =>
            r["event"] === "[ts-sdk.runtime] Task cannot resume a deferral" &&
            r["next_method"] === "resume_me" &&
            r["error"] === 'Task cannot resume with next_method "resume_me"',
        ),
      ).toBe(true);
      expect(result.logRecords.some((r) => String(r["event"]).includes("Operator step"))).toBe(
        false,
      );
    });

    it("fails a stub TaskHandler the same way", async () => {
      let ran = false;
      bundle.register(
        new TaskHandler("py_dag", "stub", async () => {
          ran = true;
        }),
      );

      const result = await driveSupervisor(
        makeStartupDetails("stub", "py_dag", "r1", {
          should_retry: true,
          next_method: "execute_complete",
        }),
      );

      expect(ran).toBe(false);
      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("reports Airflow's error when it could not resume a task function", async () => {
      testDag.task("plain", async () => "ran")();

      const result = await driveSupervisor(
        makeStartupDetails("plain", "test_dag", "r1", {
          should_retry: true,
          next_method: "__fail__",
          next_kwargs: { error: "Trigger timeout" },
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.some(
          (r) =>
            r["event"] === "[ts-sdk.runtime] Task cannot resume a deferral" &&
            r["error"] === "Trigger timeout",
        ),
      ).toBe(true);
    });

    it("fails an operator class task without running its hooks", async () => {
      const calls: string[] = [];
      class Noisy extends BaseOperator<void, number> {
        preExecute(): void {
          calls.push("pre");
        }

        execute(): number {
          calls.push("execute");
          return 1;
        }
      }
      const NoisyOperator = defineProviderOperator<void, number>(
        { module: "my_company.operators", className: "NoisyOperator", params: {} },
        Noisy,
      );
      testDag.task("noisy", NoisyOperator())();

      const result = await driveSupervisor(
        makeStartupDetails("noisy", "test_dag", "r1", {
          should_retry: true,
          next_method: "execute_complete",
        }),
      );

      expect(calls).toEqual([]);
      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("fails a built-in operator that cannot resume with that method, without retry", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
        { taskId: "trigger" },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", {
          should_retry: true,
          next_method: "other",
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(result.runtimeRequests).toEqual([]);
    });

    it("still resumes a built-in operator with execute_complete", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
        { taskId: "trigger" },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", {
          next_method: "execute_complete",
          next_kwargs: { event: "garbage" },
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.some(
          (r) => r["event"] === "[ts-sdk.runtime] Task cannot resume a deferral",
        ),
      ).toBe(false);
    });
  });

  describe("a task that asks Airflow to run it again", () => {
    const RUN_AT = new Date("2026-04-23T00:05:00Z");

    it("sends RescheduleTask for a task function that throws the signal, with no retry or XCom", async () => {
      testDag.task("wait", async () => {
        throw new RescheduleSignal(RUN_AT);
      })();

      const result = await driveSupervisor(
        makeStartupDetails("wait", "test_dag", "r1", { should_retry: true }),
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "RescheduleTask",
        state: "up_for_reschedule",
        reschedule_date: "2026-04-23T00:05:00.000Z",
      });
      expect(requestsOf(result, "SetXCom")).toEqual([]);
      expect(
        result.logRecords.some(
          (r) =>
            r["event"] === "[ts-sdk.runtime] Sensor not done, rescheduling" &&
            r["reschedule_date"] === "2026-04-23T00:05:00.000Z",
        ),
      ).toBe(true);
    });

    it("sends RescheduleTask for a stub TaskHandler, which has no Dag of its own", async () => {
      bundle.register(
        new TaskHandler("py_dag", "stub", async () => {
          throw new RescheduleSignal(RUN_AT);
        }),
      );

      const result = await driveSupervisor(makeStartupDetails("stub", "py_dag"));

      expect(result.firstResponse!.body).toMatchObject({ type: "RescheduleTask" });
    });

    it("skips postExecute and the XCom push of an operator class that throws the signal", async () => {
      const calls: string[] = [];
      class Waiting extends BaseOperator<void, number> {
        execute(): number {
          calls.push("execute");
          throw new RescheduleSignal(RUN_AT);
        }

        postExecute(): void {
          calls.push("postExecute");
        }
      }
      const WaitingOperator = defineProviderOperator<void, number>(
        { module: "my_company.operators", className: "WaitingOperator", params: {} },
        Waiting,
      );
      testDag.task("waiting", WaitingOperator())();

      const result = await driveSupervisor(makeStartupDetails("waiting"));

      expect(calls).toEqual(["execute"]);
      expect(result.firstResponse!.body).toMatchObject({ type: "RescheduleTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([]);
    });

    it("sends the RescheduleTask a built-in operator builds", async () => {
      testDag.task(
        "builtin",
        brandOperator<Operator<void, void>>({
          operatorName: "WaitOperator",
          execute: async (op) => op.reschedule(RUN_AT),
        }),
      )();

      const result = await driveSupervisor(makeStartupDetails("builtin"));

      expect(result.firstResponse!.body).toMatchObject({
        type: "RescheduleTask",
        state: "up_for_reschedule",
        reschedule_date: "2026-04-23T00:05:00.000Z",
      });
    });

    it("ends a built-in operator that throws the signal as a reschedule too", async () => {
      testDag.task(
        "builtin",
        brandOperator<Operator<void, void>>({
          operatorName: "WaitOperator",
          execute: async () => {
            throw new RescheduleSignal(RUN_AT);
          },
        }),
      )();

      const result = await driveSupervisor(makeStartupDetails("builtin"));

      expect(result.firstResponse!.body).toMatchObject({ type: "RescheduleTask" });
    });

    it("fails a SensorTimeoutError without retry, though the task has retries left", async () => {
      testDag.task("slow", async () => {
        throw new SensorTimeoutError("waited too long");
      })();

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", { should_retry: true }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.some(
          (r) =>
            r["event"] === "[ts-sdk.runtime] Sensor timed out" && r["error"] === "waited too long",
        ),
      ).toBe(true);
    });

    it("skips a task that throws SkipError", async () => {
      testDag.task("skipper", async () => {
        throw new SkipError("nothing to wait for");
      })();

      const result = await driveSupervisor(makeStartupDetails("skipper"));

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "skipped" });
    });

    it("gives a task its reschedule count, and the first reschedule date from the run context", async () => {
      let seen: unknown;
      testDag.task("again", async () => {
        const state = getSensorRunState();
        seen = {
          count: getContext().ti.taskRescheduleCount,
          rescheduleCount: state.rescheduleCount,
          first: state.firstRescheduleStart,
        };
      })();

      await driveSupervisor(
        makeStartupDetails("again", "test_dag", "r1", {
          task_reschedule_count: 2,
          // The supervisor sends a date-time as a msgpack timestamp, which decodes to a Date.
          first_task_reschedule_start_date: new Date("2026-04-22T23:59:00Z"),
        }),
      );

      expect(seen).toEqual({
        count: 2,
        rescheduleCount: 2,
        first: new Date("2026-04-22T23:59:00Z"),
      });
    });

    it("gives a first run a zero count and no first reschedule date", async () => {
      let seen: unknown;
      testDag.task("first_run", async () => {
        const state = getSensorRunState();
        seen = { count: getContext().ti.taskRescheduleCount, first: state.firstRescheduleStart };
      })();

      await driveSupervisor(makeStartupDetails("first_run"));

      expect(seen).toEqual({ count: 0, first: null });
    });

    it("asks the supervisor for the first reschedule date when the run context lacks it", async () => {
      let fetched: unknown;
      testDag.task("fetching", async () => {
        fetched = await getSensorRunState().fetchFirstRescheduleStart();
      })();

      const result = await driveSupervisor(
        makeStartupDetails("fetching", "test_dag", "r1", { task_reschedule_count: 1 }),
        (type) =>
          type === "GetTaskRescheduleStartDate"
            ? {
                body: {
                  type: "TaskRescheduleStartDate",
                  start_date: new Date("2026-04-22T23:58:00Z"),
                },
              }
            : null,
      );

      expect(requestsOf(result, "GetTaskRescheduleStartDate")).toEqual([
        { type: "GetTaskRescheduleStartDate", ti_id: "ti-1", try_number: 1 },
      ]);
      expect(fetched).toEqual(new Date("2026-04-22T23:58:00Z"));
    });
  });

  describe("a sensor task", () => {
    const SECOND = 1000;
    const outcomeOf = (result: MockResult) => result.firstResponse!.body as Record<string, unknown>;
    const xcomValues = (result: MockResult) =>
      requestsOf(result, "SetXCom").map((request) => [request["key"], request["value"]]);

    it("succeeds in poke mode once the poke is done, and pushes its value as return_value", async () => {
      let pokes = 0;
      testDag.sensor(
        "wait",
        async () => {
          pokes += 1;
          return pokes < 3 ? false : { done: true, value: { pokes } };
        },
        { pokeInterval: 0 },
      )();

      const result = await driveSupervisor(makeStartupDetails("wait"));

      expect(outcomeOf(result)).toMatchObject({ type: "SucceedTask" });
      expect(pokes).toBe(3);
      expect(xcomValues(result)).toEqual([["return_value", { pokes: 3 }]]);
    });

    it("writes the poke loop's records to the task log at their level", async () => {
      let pokes = 0;
      testDag.sensor(
        "wait",
        async () => {
          pokes += 1;
          if (pokes === 1) throw new Error("backend down");
          return pokes > 2;
        },
        { pokeInterval: 0, silentFail: true },
      )();

      const result = await driveSupervisor(makeStartupDetails("wait"));

      expect(outcomeOf(result)).toMatchObject({ type: "SucceedTask" });
      const records = result.logRecords.map((r) => [r["level"], r["event"]]);
      expect(records).toContainEqual([
        "error",
        expect.stringContaining("[ts-sdk.runtime] Sensor poke failed:") as string,
      ]);
      expect(records).toContainEqual(["info", "[ts-sdk.runtime] Success criteria met. Exiting."]);
    });

    it("pushes no XCom when the poke is done without a value", async () => {
      testDag.sensor("wait", async () => true)();

      const result = await driveSupervisor(makeStartupDetails("wait"));

      expect(outcomeOf(result)).toMatchObject({ type: "SucceedTask" });
      expect(xcomValues(result)).toEqual([]);
    });

    it("pushes no XCom when the sensor sets doXcomPush to false", async () => {
      testDag.sensor("wait", async () => ({ done: true, value: 1 }), { doXcomPush: false })();

      const result = await driveSupervisor(makeStartupDetails("wait"));

      expect(outcomeOf(result)).toMatchObject({ type: "SucceedTask" });
      expect(xcomValues(result)).toEqual([]);
    });

    it("hands the poke the arguments its Dag's call bound", async () => {
      let seen: unknown;
      testDag.sensor("wait", async ({ path, minSize }: { path: string; minSize: number }) => {
        seen = { path, minSize };
        return true;
      })({ path: "/data/report.csv", minSize: 10 });

      await driveSupervisor(
        makeStartupDetails("wait", "test_dag", "r1", {
          arg_bindings: [
            { name: "path", kind: "literal", value: "/data/report.csv" },
            { name: "min_size", kind: "literal", value: 10 },
          ],
        }),
      );

      expect(seen).toEqual({ path: "/data/report.csv", minSize: 10 });
    });

    it("honours the renames of a poke wrapped in withArgNames", async () => {
      let seen: unknown;
      testDag.sensor(
        "wait",
        withArgNames({ path: "file_path" }, async ({ path }: { path: string }) => {
          seen = path;
          return true;
        }),
      )({ path: "/data/report.csv" });

      await driveSupervisor(
        makeStartupDetails("wait", "test_dag", "r1", {
          arg_bindings: [{ name: "file_path", kind: "literal", value: "/data/report.csv" }],
        }),
      );

      expect(seen).toBe("/data/report.csv");
    });

    it("reschedules in reschedule mode when the poke is not done, with no retry or XCom", async () => {
      testDag.sensor("wait", async () => false, { mode: "reschedule", pokeInterval: 300 })();

      const before = Date.now();
      const result = await driveSupervisor(
        makeStartupDetails("wait", "test_dag", "r1", { should_retry: true }),
      );
      const after = Date.now();

      expect(outcomeOf(result)).toMatchObject({
        type: "RescheduleTask",
        state: "up_for_reschedule",
      });
      const at = Date.parse(outcomeOf(result)["reschedule_date"] as string);
      expect(at).toBeGreaterThanOrEqual(before + 300 * SECOND);
      expect(at).toBeLessThanOrEqual(after + 300 * SECOND);
      expect(requestsOf(result, "SetXCom")).toEqual([]);
      expect(requestsOf(result, "GetTaskRescheduleStartDate")).toEqual([]);
    });

    it("succeeds on a later run when the poke is done, and pushes its value", async () => {
      testDag.sensor("wait", async () => ({ done: true, value: "found" }), {
        mode: "reschedule",
      })();

      const result = await driveSupervisor(
        makeStartupDetails("wait", "test_dag", "r1", {
          task_reschedule_count: 2,
          first_task_reschedule_start_date: new Date(Date.now() - 60 * SECOND),
        }),
      );

      expect(outcomeOf(result)).toMatchObject({ type: "SucceedTask" });
      expect(xcomValues(result)).toEqual([["return_value", "found"]]);
    });

    it("fails without retry once the timeout counted from the first reschedule has passed", async () => {
      testDag.sensor("wait", async () => false, { mode: "reschedule", timeout: 60 })();

      const result = await driveSupervisor(
        makeStartupDetails("wait", "test_dag", "r1", {
          should_retry: true,
          task_reschedule_count: 2,
          first_task_reschedule_start_date: new Date(Date.now() - 120 * SECOND),
        }),
      );

      expect(outcomeOf(result)).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.some(
          (r) =>
            r["event"] === "[ts-sdk.runtime] Sensor timed out" &&
            String(r["error"]).includes("exceeds the specified timeout of 60"),
        ),
      ).toBe(true);
    });

    it("reschedules, not times out, while the first reschedule is within the timeout", async () => {
      testDag.sensor("wait", async () => false, {
        mode: "reschedule",
        timeout: 600,
        pokeInterval: 30,
      })();

      const result = await driveSupervisor(
        makeStartupDetails("wait", "test_dag", "r1", {
          task_reschedule_count: 2,
          first_task_reschedule_start_date: new Date(Date.now() - 120 * SECOND),
        }),
      );

      expect(outcomeOf(result)).toMatchObject({ type: "RescheduleTask" });
    });

    it("asks the supervisor for the first reschedule date when the run context lacks it", async () => {
      testDag.sensor("wait", async () => false, { mode: "reschedule", timeout: 60 })();

      const result = await driveSupervisor(
        makeStartupDetails("wait", "test_dag", "r1", { task_reschedule_count: 1 }),
        (type) =>
          type === "GetTaskRescheduleStartDate"
            ? {
                body: {
                  type: "TaskRescheduleStartDate",
                  start_date: new Date(Date.now() - 120 * SECOND),
                },
              }
            : null,
      );

      expect(requestsOf(result, "GetTaskRescheduleStartDate")).toHaveLength(1);
      expect(outcomeOf(result)).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("skips the task when it times out with softFail", async () => {
      testDag.sensor("wait", async () => false, {
        mode: "reschedule",
        timeout: 60,
        softFail: true,
      })();

      const result = await driveSupervisor(
        makeStartupDetails("wait", "test_dag", "r1", {
          task_reschedule_count: 1,
          first_task_reschedule_start_date: new Date(Date.now() - 120 * SECOND),
        }),
      );

      expect(outcomeOf(result)).toMatchObject({ type: "TaskState", state: "skipped" });
    });

    it("keeps poking after a poke error with silentFail, and fails the task without it", async () => {
      let pokes = 0;
      const flaky = async () => {
        pokes += 1;
        if (pokes < 3) throw new Error(`flaky poke ${pokes}`);
        return { done: true, value: pokes };
      };
      testDag.sensor("silent", flaky, { pokeInterval: 0, silentFail: true })();
      testDag.sensor("loud", async () => {
        throw new Error("broken poke");
      })();

      const silent = await driveSupervisor(makeStartupDetails("silent"));
      const loud = await driveSupervisor(makeStartupDetails("loud"));

      expect(outcomeOf(silent)).toMatchObject({ type: "SucceedTask" });
      expect(pokes).toBe(3);
      expect(outcomeOf(loud)).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("skips the task when a poke throws and neverFail is set", async () => {
      testDag.sensor(
        "wait",
        async () => {
          throw new Error("always broken");
        },
        { neverFail: true },
      )();

      const result = await driveSupervisor(makeStartupDetails("wait"));

      expect(outcomeOf(result)).toMatchObject({ type: "TaskState", state: "skipped" });
    });

    it("retries a failing poke as a task function is retried", async () => {
      testDag.sensor("wait", async () => {
        throw new Error("broken poke");
      })();

      const result = await driveSupervisor(
        makeStartupDetails("wait", "test_dag", "r1", { should_retry: true }),
      );

      expect(outcomeOf(result)).toMatchObject({ type: "RetryTask" });
    });

    it("fails the task when the poke returns something that is not a poke result", async () => {
      testDag.sensor("wait", (() => undefined) as never)();

      const result = await driveSupervisor(makeStartupDetails("wait"));

      expect(outcomeOf(result)).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.some((r) => String(r["error"]).includes("must return a boolean")),
      ).toBe(true);
    });

    it("fails a sensor that starts with a next_method, without running the poke", async () => {
      let pokes = 0;
      testDag.sensor("wait", async () => {
        pokes += 1;
        return true;
      })();

      const result = await driveSupervisor(
        makeStartupDetails("wait", "test_dag", "r1", { next_method: "resume_me" }),
      );

      expect(outcomeOf(result)).toMatchObject({ type: "TaskState", state: "failed" });
      expect(pokes).toBe(0);
    });

    describe("of a Python Dag", () => {
      it("reschedules a stub TaskHandler sensor that is not done", async () => {
        bundle.register(
          TaskHandler.sensor("py_dag", "wait_for_report", async () => false, {
            mode: "reschedule",
            pokeInterval: 120,
          }),
        );

        const before = Date.now();
        const result = await driveSupervisor(makeStartupDetails("wait_for_report", "py_dag"));

        expect(outcomeOf(result)).toMatchObject({ type: "RescheduleTask" });
        const at = Date.parse(outcomeOf(result)["reschedule_date"] as string);
        expect(at).toBeGreaterThanOrEqual(before + 120 * SECOND);
        expect(requestsOf(result, "SetXCom")).toEqual([]);
      });

      it("succeeds with the poke value when the stub TaskHandler sensor is done", async () => {
        bundle.register(
          TaskHandler.sensor("py_dag", "wait_for_report", async () => ({
            done: true,
            value: "report.csv",
          })),
        );

        const result = await driveSupervisor(makeStartupDetails("wait_for_report", "py_dag"));

        expect(outcomeOf(result)).toMatchObject({ type: "SucceedTask" });
        expect(xcomValues(result)).toEqual([["return_value", "report.csv"]]);
      });

      it("fails a stub TaskHandler sensor without retry once its timeout has passed", async () => {
        bundle.register(
          TaskHandler.sensor("py_dag", "wait_for_report", async () => false, {
            mode: "reschedule",
            timeout: 30,
          }),
        );

        const result = await driveSupervisor(
          makeStartupDetails("wait_for_report", "py_dag", "r1", {
            should_retry: true,
            task_reschedule_count: 3,
            first_task_reschedule_start_date: new Date(Date.now() - 60 * SECOND),
          }),
        );

        expect(outcomeOf(result)).toMatchObject({ type: "TaskState", state: "failed" });
      });

      it("hands the poke of a stub TaskHandler sensor the arguments Airflow bound", async () => {
        let seen: unknown;
        bundle.register(
          TaskHandler.sensor(
            "py_dag",
            "wait_for_file",
            async ({ filePath }: { filePath: string }) => {
              seen = filePath;
              return true;
            },
          ),
        );

        await driveSupervisor(
          makeStartupDetails("wait_for_file", "py_dag", "r1", {
            arg_bindings: [{ name: "file_path", kind: "literal", value: "/data/x.csv" }],
          }),
        );

        expect(seen).toBe("/data/x.csv");
      });
    });

    describe("of an operator class", () => {
      class FileReady extends BaseSensor<void, string> {
        override settings() {
          return { mode: "reschedule", pokeInterval: 45 } as const;
        }

        poke(): PokeResult<string> {
          return false;
        }
      }
      const FileReadyOperator = defineProviderOperator<void, string | undefined>(
        { module: "my_company.sensors", className: "FileReady", params: {} },
        FileReady,
      );

      it("runs with the settings of its class", async () => {
        testDag.task("ready", FileReadyOperator())();

        const before = Date.now();
        const result = await driveSupervisor(makeStartupDetails("ready"));

        expect(outcomeOf(result)).toMatchObject({ type: "RescheduleTask" });
        const at = Date.parse(outcomeOf(result)["reschedule_date"] as string);
        expect(at).toBeGreaterThanOrEqual(before + 45 * SECOND);
        expect(at).toBeLessThanOrEqual(Date.now() + 45 * SECOND);
      });

      it("runs with the options of the task over the settings of its class", async () => {
        testDag.task("ready", FileReadyOperator(), { pokeInterval: 200 })();

        const before = Date.now();
        const result = await driveSupervisor(makeStartupDetails("ready"));

        expect(outcomeOf(result)).toMatchObject({ type: "RescheduleTask" });
        const at = Date.parse(outcomeOf(result)["reschedule_date"] as string);
        expect(at).toBeGreaterThanOrEqual(before + 200 * SECOND);
      });

      it("honours the timeout the options of the task set", async () => {
        testDag.task("ready", FileReadyOperator(), { timeout: 30 })();

        const result = await driveSupervisor(
          makeStartupDetails("ready", "test_dag", "r1", {
            task_reschedule_count: 2,
            first_task_reschedule_start_date: new Date(Date.now() - 90 * SECOND),
          }),
        );

        expect(outcomeOf(result)).toMatchObject({ type: "TaskState", state: "failed" });
      });
    });
  });

  it("fails the task without pushing when the handler returns a value JSON cannot carry", async () => {
    testDag.task("dated", async () => ({ fetchedAt: new Date(0) }))();

    const result = await driveSupervisor(makeStartupDetails("dated"));

    expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    expect(result.runtimeRequests.filter((r) => r.type === "SetXCom")).toHaveLength(0);
    expect(
      result.logRecords.some(
        (r) =>
          r["event"] === "[ts-sdk.runtime] Task failed" &&
          String(r["error"]).includes(
            "SetXCom request holds a Date at value.fetchedAt, which JSON cannot carry",
          ),
      ),
    ).toBe(true);
  });

  it("does NOT push return_value XCom when the task sets doXcomPush to false", async () => {
    testDag.task("quiet", async () => "my-result", { doXcomPush: false })();

    const result = await driveSupervisor(makeStartupDetails("quiet"));

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(requestsOf(result, "SetXCom")).toEqual([]);
  });

  describe("an operator class task", () => {
    interface ScaleArgs {
      readonly baseValue: number;
      readonly factor?: number;
    }

    /** Keeps its phases in an instance field, and sends them from postExecute. */
    class Scale extends BaseOperator<ScaleArgs, number> {
      private readonly phases: string[] = [];
      private seen: ScaleArgs | undefined;

      preExecute(args: ScaleArgs): void {
        this.phases.push("pre");
        this.seen = args;
      }

      execute({ baseValue, factor = 2 }: ScaleArgs): number {
        this.phases.push("execute");
        return baseValue * factor;
      }

      async postExecute(args: ScaleArgs): Promise<void> {
        this.phases.push(this.seen === args ? "post" : "post-with-other-args");
        await getClient().setXCom({ key: "phases", value: this.phases });
      }
    }

    const scaleMeta = {
      module: "my_company.operators",
      className: "ScaleOperator",
      params: { baseValue: { name: "base_value", required: true }, factor: { name: "factor" } },
    };
    const ScaleOperator = defineProviderOperator<ScaleArgs, number>(scaleMeta, Scale);

    const acceptXComs: Responder = (msgType) => (msgType === "SetXCom" ? { body: null } : null);

    it("runs the hooks in order on one instance, then pushes the result", async () => {
      testDag.task("scale", ScaleOperator({ baseValue: 3, factor: 7 }))();

      const result = await driveSupervisor(
        makeStartupDetails("scale", "test_dag", "r1", {
          arg_bindings: [
            { name: "baseValue", kind: "literal", value: 3 },
            { name: "factor", kind: "literal", value: 7 },
          ],
        }),
        acceptXComs,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toMatchObject([
        { key: "phases", value: ["pre", "execute", "post"] },
        { key: "return_value", value: 21 },
      ]);
      const steps = result.logRecords
        .filter((r) => r["event"] === "[ts-sdk.runtime] Operator step")
        .map((r) => r["step"]);
      expect(steps).toEqual(["bind", "preExecute", "execute", "postExecute", "push"]);
    });

    it("hands the hooks the declared arguments by TypeScript name, whichever spelling bound them", async () => {
      testDag.task("scale", ScaleOperator({ baseValue: 3 }))();

      const result = await driveSupervisor(
        makeStartupDetails("scale", "test_dag", "r1", {
          arg_bindings: [
            { name: "base_value", kind: "literal", value: 5 },
            { name: "unrelated", kind: "literal", value: "x" },
          ],
        }),
        acceptXComs,
      );

      expect(requestsOf(result, "SetXCom")[1]).toMatchObject({ key: "return_value", value: 10 });
      // An argument the call left out is no miss to log: only a destructured one the call lacked is.
      expect(
        result.logRecords.some((r) => String(r["event"]).includes("not bound by this task's call")),
      ).toBe(false);
    });

    it("pulls an upstream result into the argument it was called with", async () => {
      const produce = testDag.task("produce", () => 3)();
      testDag.task("scale", ScaleOperator({ baseValue: produce, factor: 7 }))();

      const result = await driveSupervisor(
        makeStartupDetails("scale", "test_dag", "r1", {
          arg_bindings: [
            { name: "baseValue", kind: "xcom", task_id: "produce" },
            { name: "factor", kind: "literal", value: 7 },
          ],
        }),
        (msgType, body) =>
          msgType === "GetXCom"
            ? { body: { type: "XComResult", key: body["key"], value: 3 } }
            : acceptXComs(msgType, body),
      );

      expect(requestsOf(result, "GetXCom")[0]).toMatchObject({ task_id: "produce" });
      expect(requestsOf(result, "SetXCom")[1]).toMatchObject({ key: "return_value", value: 21 });
    });

    describe("template fields", () => {
      class Greet extends BaseOperator<{ readonly greeting: string }, string> {
        preExecuteSaw: string | undefined;

        preExecute({ greeting }: { readonly greeting: string }): void {
          this.preExecuteSaw = greeting;
        }

        execute({ greeting }: { readonly greeting: string }): string {
          return `${greeting} (pre saw ${this.preExecuteSaw})`;
        }
      }
      const GreetOperator = defineProviderOperator<{ readonly greeting: string }, string>(
        {
          module: "my_company.operators",
          className: "GreetOperator",
          params: { greeting: { name: "greeting", required: true } },
          templateFields: ["greeting"],
        },
        Greet,
      );
      const greetDetails = () =>
        makeStartupDetails("greet", "test_dag", "r1", {
          arg_bindings: [{ name: "greeting", kind: "literal", value: "run={{ run_id }}" }],
        });

      it("renders through the supervisor before preExecute", async () => {
        testDag.task("greet", GreetOperator({ greeting: "run={{ run_id }}" }))();

        const result = await driveSupervisor(greetDetails(), (msgType, body) =>
          msgType === "RenderTemplateFields"
            ? {
                body: {
                  type: "RenderedTemplateFieldsResult",
                  values: {
                    greeting: `rendered ${String((body["values"] as Record<string, unknown>)["greeting"])}`,
                  },
                },
              }
            : acceptXComs(msgType, body),
        );

        expect(requestsOf(result, "RenderTemplateFields")).toMatchObject([
          { values: { greeting: "run={{ run_id }}" } },
        ]);
        expect(requestsOf(result, "SetXCom")).toMatchObject([
          {
            key: "return_value",
            value: "rendered run={{ run_id }} (pre saw rendered run={{ run_id }})",
          },
        ]);
        const steps = result.logRecords
          .filter((r) => r["event"] === "[ts-sdk.runtime] Operator step")
          .map((r) => r["step"]);
        expect(steps).toEqual(["bind", "render", "preExecute", "execute", "push"]);
      });

      it("fails the task with the supervisor's message when a template does not render", async () => {
        testDag.task("greet", GreetOperator({ greeting: "run={{ run_id }}" }))();
        const message =
          "Template field 'greeting' failed to render: UndefinedError: 'x' is undefined";

        const result = await driveSupervisor(greetDetails(), (msgType, body) =>
          msgType === "RenderTemplateFields"
            ? {
                body: null,
                error: { error: "GENERIC_ERROR", detail: { status_code: null, message } },
              }
            : acceptXComs(msgType, body),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
        expect(requestsOf(result, "SetXCom")).toEqual([]);
        expect(result.logRecords).toContainEqual(
          expect.objectContaining({ event: "[ts-sdk.runtime] Task failed", error: message }),
        );
      });
    });

    it("fails before preExecute when a required argument was not passed", async () => {
      testDag.task("scale", ScaleOperator({ baseValue: 3 }))();

      const result = await driveSupervisor(
        makeStartupDetails("scale", "test_dag", "r1", {
          arg_bindings: [{ name: "factor", kind: "literal", value: 7 }],
        }),
        acceptXComs,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(requestsOf(result, "SetXCom")).toEqual([]);
      expect(result.logRecords).toContainEqual(
        expect.objectContaining({
          event: "[ts-sdk.runtime] Cannot bind this task's call arguments",
          error: 'Required argument "baseValue" (Python "base_value") was not passed to this task',
        }),
      );
    });

    it.each([
      ["preExecute", ["pre"]],
      ["execute", ["pre", "execute"]],
      ["postExecute", ["pre", "execute", "post"]],
    ] as const)("fails for retry and pushes no return_value when %s throws", async (hook, ran) => {
      const calls: string[] = [];
      class Failing extends BaseOperator<void, string> {
        preExecute(): void {
          calls.push("pre");
          if (hook === "preExecute") throw new Error("pre failed");
        }
        execute(): string {
          calls.push("execute");
          if (hook === "execute") throw new Error("execute failed");
          return "value";
        }
        postExecute(): void {
          calls.push("post");
          if (hook === "postExecute") throw new Error("post failed");
        }
      }
      const FailingOperator = defineProviderOperator<void, string>(
        { module: "my_company.operators", className: "FailingOperator", params: {} },
        Failing,
      );
      testDag.task("failing", FailingOperator())();

      const result = await driveSupervisor(
        makeStartupDetails("failing", "test_dag", "r1", { should_retry: true }),
        acceptXComs,
      );

      expect(calls).toEqual(ran);
      expectRetryWithoutReason(
        result,
        `${hook === "preExecute" ? "pre" : hook === "execute" ? "execute" : "post"} failed`,
      );
      expect(requestsOf(result, "SetXCom")).toEqual([]);
    });

    it("pushes no return_value when the operator returns null", async () => {
      class Nothing extends BaseOperator<void, null> {
        execute(): null {
          return null;
        }
      }
      const NothingOperator = defineProviderOperator<void, null>(
        { module: "my_company.operators", className: "NothingOperator", params: {} },
        Nothing,
      );
      testDag.task("nothing", NothingOperator())();

      const result = await driveSupervisor(makeStartupDetails("nothing"), acceptXComs);

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([]);
    });

    describe("with an execution timeout", () => {
      class Timed extends BaseOperator<{ pauseMs: number }, string> {
        async preExecute({ pauseMs }: { pauseMs: number }): Promise<void> {
          await sleep(pauseMs);
        }
        async execute({ pauseMs }: { pauseMs: number }): Promise<string> {
          await sleep(pauseMs);
          return "done";
        }
      }
      const TimedOperator = defineProviderOperator<{ pauseMs: number }, string>(
        {
          module: "my_company.operators",
          className: "TimedOperator",
          params: { pauseMs: { name: "pause_ms", required: true } },
        },
        Timed,
      );
      const timedDetails = (pauseMs: number) =>
        makeStartupDetails("timed", "test_dag", "r1", {
          execution_timeout: 0.1,
          arg_bindings: [{ name: "pauseMs", kind: "literal", value: pauseMs }],
        });

      it("times only execute, once, so a slow preExecute does not count", async () => {
        testDag.task("timed", TimedOperator({ pauseMs: 70 }))();

        const result = await driveSupervisor(timedDetails(70), acceptXComs);

        // 140 ms of hooks in all, against a 100 ms timeout.
        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(requestsOf(result, "SetExecutionTimeout")).toHaveLength(1);
        expect(requestsOf(result, "SetXCom")).toMatchObject([{ value: "done" }]);
      });

      it("fails the task when execute runs past the timeout", async () => {
        testDag.task("timed", TimedOperator({ pauseMs: 400 }))();

        const result = await driveSupervisor(timedDetails(400), acceptXComs);

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
        expect(requestsOf(result, "SetXCom")).toEqual([]);
      });
    });

    describe("with onKill", () => {
      /** Starts a job in execute, and reports what it cancelled from onKill. */
      class Cancellable extends BaseOperator<{ pauseMs: number }, string> {
        private jobId = "";

        async execute({ pauseMs }: { pauseMs: number }): Promise<string> {
          this.jobId = "job-1";
          if (pauseMs === 0) {
            process.emit("SIGTERM");
            throw new Error("interrupted");
          }
          await sleep(pauseMs);
          return "done";
        }

        async onKill(): Promise<void> {
          await sleep(20);
          await getClient().setXCom({
            key: "killed",
            value: { jobId: this.jobId, aborted: getContext().signal.aborted },
          });
        }
      }
      const CancellableOperator = defineProviderOperator<{ pauseMs: number }, string>(
        {
          module: "my_company.operators",
          className: "CancellableOperator",
          params: { pauseMs: { name: "pause_ms", required: true } },
        },
        Cancellable,
      );
      const cancellableDetails = (pauseMs: number, executionTimeout?: number) =>
        makeStartupDetails("cancellable", "test_dag", "r1", {
          ...(executionTimeout !== undefined && { execution_timeout: executionTimeout }),
          arg_bindings: [{ name: "pauseMs", kind: "literal", value: pauseMs }],
        });
      const killSteps = (result: MockResult) =>
        result.logRecords
          .filter((r) => r["event"] === "[ts-sdk.runtime] Operator step")
          .map((r) => r["step"]);

      it("calls onKill after SIGTERM and reports the failure once onKill is done", async () => {
        testDag.task("cancellable", CancellableOperator({ pauseMs: 0 }))();

        const result = await driveSupervisor(cancellableDetails(0), acceptXComs);

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
        expect(requestsOf(result, "SetXCom")).toEqual([
          expect.objectContaining({ key: "killed", value: { jobId: "job-1", aborted: true } }),
        ]);
        expect(killSteps(result)).toEqual(["bind", "execute", "onKill"]);
      });

      it("calls onKill when execute runs past the timeout", async () => {
        testDag.task("cancellable", CancellableOperator({ pauseMs: 400 }))();

        const result = await driveSupervisor(cancellableDetails(400, 0.1), acceptXComs);

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
        expect(requestsOf(result, "SetXCom")).toEqual([
          expect.objectContaining({ key: "killed", value: { jobId: "job-1", aborted: true } }),
        ]);
      });

      it("does not call onKill when the task succeeds", async () => {
        testDag.task("cancellable", CancellableOperator({ pauseMs: 5 }))();

        const result = await driveSupervisor(cancellableDetails(5, 5), acceptXComs);

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(killSteps(result)).not.toContain("onKill");
      });
    });
  });

  describe("triggerDagRun", () => {
    const DAG_STATE_TRIGGER = "airflow.providers.standard.triggers.external_task.DagStateTrigger";
    const OK = { body: { type: "OKResponse", ok: true } };

    function replies(queued: Record<string, { body: unknown }[]>): Responder {
      return (msgType) => queued[msgType]?.shift() ?? { body: null };
    }

    afterEach(() => {
      vi.unstubAllEnvs();
    });

    it("triggers the run, pushes the link and run id, and succeeds", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", conf: { source: "ts" }, note: "from ts" }),
        { taskId: "trigger" },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({ TriggerDagRun: [OK] }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(result.runtimeRequests.map((r) => r.type)).toEqual([
        "SetXCom",
        "TriggerDagRun",
        "SetXCom",
      ]);
      const [sent] = requestsOf(result, "TriggerDagRun");
      const runId = sent!["run_id"] as string;
      expect(runId).toMatch(/^manual__\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{6})?\+00:00$/);
      expect(new Date(sent!["logical_date"] as string).getTime()).toBe(
        new Date(runId.slice("manual__".length)).getTime(),
      );
      expect(sent).toMatchObject({
        dag_id: "downstream",
        conf: { source: "ts" },
        reset_dag_run: false,
        note: "from ts",
        run_after: null,
      });
      expect(requestsOf(result, "SetXCom")).toEqual([
        expect.objectContaining({
          key: "_link_TriggerDagRunLink",
          value: `/dags/downstream/runs/${runId}`,
          task_id: "trigger",
        }),
        expect.objectContaining({ key: "trigger_run_id", value: runId, task_id: "trigger" }),
      ]);
    });

    it("builds the link on AIRFLOW__API__BASE_URL when the environment sets it", async () => {
      vi.stubEnv("AIRFLOW__API__BASE_URL", "https://airflow.example.com/sub/");
      testDag.task(triggerDagRun({ dagId: "downstream", runId: "given" }), { taskId: "trigger" })();

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({ TriggerDagRun: [OK] }),
      );

      expect(requestsOf(result, "TriggerDagRun")[0]).toMatchObject({ run_id: "given" });
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
        value: "https://airflow.example.com/sub/dags/downstream/runs/given",
      });
    });

    it.each([
      [true, "skipped"],
      [false, "failed"],
    ])(
      "with skipWhenAlreadyExists=%s, ends %s when the run exists, retries or not",
      async (skip, state) => {
        testDag.task(triggerDagRun({ dagId: "downstream", skipWhenAlreadyExists: skip }), {
          taskId: "trigger",
        })();

        const result = await driveSupervisor(
          makeStartupDetails("trigger", "test_dag", "r1", { should_retry: true }),
          replies({
            TriggerDagRun: [{ body: { type: "ErrorResponse", error: "DAGRUN_ALREADY_EXISTS" } }],
          }),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state });
        if (state === "failed") {
          expect(result.firstResponse!.body).toMatchObject({
            error: expect.stringContaining("already exists") as string,
          });
        }
        expect(requestsOf(result, "SetXCom").map((b) => b["key"])).toEqual([
          "_link_TriggerDagRunLink",
        ]);
      },
    );

    it("fails like any task error when the trigger request itself fails", async () => {
      testDag.task(triggerDagRun({ dagId: "missing" }), { taskId: "trigger" })();

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", { should_retry: true }),
        replies({
          TriggerDagRun: [
            {
              body: {
                type: "ErrorResponse",
                error: "API_SERVER_ERROR",
                detail: { status_code: 404 },
              },
            },
          ],
        }),
      );

      expectRetryWithoutReason(result, "TriggerDagRun failed: API_SERVER_ERROR");
    });

    it("refuses to trigger a paused Dag when failWhenDagIsPaused is set", async () => {
      testDag.task(triggerDagRun({ dagId: "downstream", failWhenDagIsPaused: true }), {
        taskId: "trigger",
      })();

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({
          GetDag: [{ body: { type: "DagResult", dag_id: "downstream", is_paused: true } }],
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(requestsOf(result, "GetDag")).toEqual([{ type: "GetDag", dag_id: "downstream" }]);
      expect(requestsOf(result, "TriggerDagRun")).toEqual([]);
    });

    it("polls the run's state until it reaches an allowed state", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, pokeInterval: 0 }),
        { taskId: "trigger" },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({
          TriggerDagRun: [OK],
          GetDagRunState: [
            { body: { type: "DagRunStateResult", state: "queued" } },
            { body: { type: "DagRunStateResult", state: "running" } },
            { body: { type: "DagRunStateResult", state: "success" } },
          ],
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      const runId = requestsOf(result, "TriggerDagRun")[0]!["run_id"];
      expect(requestsOf(result, "GetDagRunState")).toEqual(
        Array(3).fill({ type: "GetDagRunState", dag_id: "downstream", run_id: runId }),
      );
    });

    it("fails, with retries honoured, when the polled run reaches a failed state", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, pokeInterval: 0 }),
        { taskId: "trigger" },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", { should_retry: true }),
        replies({
          TriggerDagRun: [OK],
          GetDagRunState: [{ body: { type: "DagRunStateResult", state: "failed" } }],
        }),
      );

      expectRetryWithoutReason(result, "downstream failed with failed state failed");
    });

    it("defers to DagStateTrigger with the kwargs Python's serializer writes", async () => {
      testDag.task(
        triggerDagRun({
          dagId: "downstream",
          waitForCompletion: true,
          deferrable: true,
          pokeInterval: 5,
          allowedStates: ["success"],
          failedStates: ["failed", "queued"],
        }),
        { taskId: "trigger" },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({ TriggerDagRun: [OK] }),
      );

      const runId = requestsOf(result, "TriggerDagRun")[0]!["run_id"];
      expect(result.firstResponse!.body).toEqual({
        type: "DeferTask",
        state: "deferred",
        classpath: DAG_STATE_TRIGGER,
        trigger_kwargs: {
          dag_id: "downstream",
          states: ["success", "failed", "queued"],
          poll_interval: 5,
          run_ids: [runId],
          execution_dates: null,
        },
        trigger_timeout: null,
        queue: null,
        next_method: "execute_complete",
        next_kwargs: {},
      });
      expect(requestsOf(result, "GetDagRunState")).toEqual([]);
    });

    it.each([
      ["False", null],
      ["True", "default"],
    ])(
      "with AIRFLOW__TRIGGERER__QUEUES_ENABLED=%s, hands the trigger the queue %s",
      async (enabled, queue) => {
        vi.stubEnv("AIRFLOW__TRIGGERER__QUEUES_ENABLED", enabled);
        testDag.task(
          triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
          { taskId: "trigger" },
        )();

        const result = await driveSupervisor(
          makeStartupDetails("trigger"),
          replies({ TriggerDagRun: [OK] }),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "DeferTask", queue });
      },
    );

    it("ignores deferrable without waitForCompletion, as Python does", async () => {
      testDag.task(triggerDagRun({ dagId: "downstream", deferrable: true }), {
        taskId: "trigger",
      })();

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({ TriggerDagRun: [OK] }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    });

    function resumedWith(state: string, runId = "manual__2026-09-29T12:00:00+00:00") {
      return {
        next_method: "execute_complete",
        next_kwargs: {
          event: {
            __classname__: "builtins.tuple",
            __version__: 1,
            __data__: [
              DAG_STATE_TRIGGER,
              {
                dag_id: "downstream",
                states: ["success", "failed"],
                poll_interval: 60,
                run_ids: [runId],
                execution_dates: null,
                [runId]: state,
              },
            ],
          },
        },
      };
    }

    it("succeeds on resume when the triggered run finished in an allowed state", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
        { taskId: "trigger" },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", resumedWith("success")),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(result.runtimeRequests).toEqual([]);
    });

    it("fails on resume when the triggered run finished in a failed state", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
        { taskId: "trigger" },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", resumedWith("failed")),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("fails on resume when the event cannot be read", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
        { taskId: "trigger" },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", {
          next_method: "execute_complete",
          next_kwargs: { event: "garbage" },
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("fails on resume through __fail__, when the trigger failed or timed out", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
        { taskId: "trigger" },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", {
          should_retry: true,
          next_method: "__fail__",
          next_kwargs: { error: "Trigger timeout", traceback: ["Traceback", "TimeoutError"] },
        }),
      );

      expectRetryWithoutReason(result, "Trigger timeout");
      expect(
        result.logRecords.some((r) =>
          String(r["event"]).includes("Task could not be resumed:\nTraceback"),
        ),
      ).toBe(true);
    });
  });
  describe("human-in-the-loop", () => {
    const CREATED = { body: { type: "HITLDetailRequestResult", ti_id: "ti-1" } };
    // What `handle_event_submit` stores: what the task parked with, plus the response as `event`,
    // with `responded_at` in serde's datetime encoding.
    const RESPONDED_AT = {
      __classname__: "pendulum.datetime.DateTime",
      __version__: 2,
      __data__: {
        timestamp: 1791462615.123456,
        tz: {
          __classname__: "builtins.tuple",
          __version__: 1,
          __data__: ["UTC", "pendulum.tz.timezone.Timezone", 1, true],
        },
      },
    };

    function parkedWith(taskId: string, tiContext: Record<string, unknown> = {}) {
      return driveSupervisor(
        makeStartupDetails(taskId, "test_dag", "r1", tiContext),
        (msgType, body) => {
          if (msgType === "CreateHITLDetailPayload") return CREATED;
          if (msgType === "GetXCom") {
            return { body: { type: "XComResult", key: body["key"], value: { version: "1.4" } } };
          }
          return null;
        },
      );
    }

    /** The task parks with empty `next_kwargs`, so a resume carries only the response. */
    function resumedWith(taskId: string, event: unknown, tiContext: Record<string, unknown> = {}) {
      return driveSupervisor(
        makeStartupDetails(taskId, "test_dag", "r1", {
          next_method: "execute_complete",
          next_kwargs: { event },
          ...tiContext,
        }),
      );
    }

    function answer(
      chosen: string[],
      user: unknown = { id: "1", name: "Ada" },
      paramsInput: Record<string, unknown> = {},
    ) {
      return {
        chosen_options: chosen,
        params_input: paramsInput,
        responded_at: RESPONDED_AT,
        responded_by_user: user,
        timedout: user === null,
      };
    }

    function requestTypes(result: MockResult) {
      return result.runtimeRequests.map((r) => r.type);
    }

    it("writes the request with rendered text and parks in awaiting_input", async () => {
      const build = testDag.task("build", async () => ({ version: "1.4" }));
      testDag.task(
        "sign_off",
        approval({
          subject: ({ report }: { report: { version: string } }) => `Ship ${report.version}?`,
          body: async ({ report }: { report: { version: string } }) => `**${report.version}**`,
          assignedUsers: [{ id: "ada", name: "Ada" }],
          responseTimeout: 3600,
        }),
      )({ report: build() });

      const result = await parkedWith("sign_off", {
        arg_bindings: [{ name: "report", kind: "xcom", task_id: "build" }],
      });

      const [created] = requestsOf(result, "CreateHITLDetailPayload");
      expect(created).toEqual({
        type: "CreateHITLDetailPayload",
        ti_id: "ti-1",
        options: ["Approve", "Reject"],
        subject: "Ship 1.4?",
        body: "**1.4**",
        defaults: null,
        multiple: false,
        params: {},
        assigned_users: [{ id: "ada", name: "Ada" }],
      });
      expect(result.firstResponse!.body).toEqual({
        type: "AwaitInputTask",
        state: "awaiting_input",
        timeout: "PT3600S",
        next_method: "execute_complete",
        next_kwargs: {},
      });
      expect(result.logRecords.filter((r) => r.level === "warning")).toEqual([]);
      expect(requestsOf(result, "SetXCom")).toEqual([]);
    });

    it("sends its defaults and multiple, with no body and no timeout as null", async () => {
      testDag.task(
        "choose",
        hitl({
          subject: "Pick",
          options: ["us", "eu"],
          defaults: ["us", "eu"],
          multiple: true,
        }),
      )();

      const result = await parkedWith("choose");

      expect(requestsOf(result, "CreateHITLDetailPayload")[0]).toMatchObject({
        body: null,
        defaults: ["us", "eu"],
        multiple: true,
      });
      expect(result.firstResponse!.body).toMatchObject({ type: "AwaitInputTask", timeout: null });
    });

    it("writes its params as Param.serialize does, with the source always task", async () => {
      testDag.task(
        "choose",
        hitl({
          subject: "Pick",
          options: ["go"],
          params: {
            region: {
              value: "us",
              description: "Where to ship",
              schema: { type: "string", enum: ["us", "eu"] },
            },
            retries: { value: 3 },
          },
        }),
      )();

      const result = await parkedWith("choose");

      expect(requestsOf(result, "CreateHITLDetailPayload")[0]).toMatchObject({
        params: {
          region: {
            value: "us",
            description: "Where to ship",
            schema: { type: "string", enum: ["us", "eu"] },
            source: "task",
          },
          retries: { value: 3, description: null, schema: {}, source: "task" },
        },
      });
    });

    it("renders the subject and the body with the renames of both", async () => {
      testDag.task(
        "choose",
        hitl({
          subject: withArgNames(
            { version: "release_version" },
            ({ version }: { version: string }) => `Ship ${version}?`,
          ),
          body: withArgNames(
            { notes: "release_notes" },
            ({ notes }: { notes: string }) => `Notes: ${notes}`,
          ),
          options: ["go"],
        }),
      )({ version: "1.4", notes: "Faster" });

      const result = await parkedWith("choose", {
        arg_bindings: [
          { name: "release_version", kind: "literal", value: "1.4" },
          { name: "release_notes", kind: "literal", value: "Faster" },
        ],
      });

      expect(requestsOf(result, "CreateHITLDetailPayload")[0]).toMatchObject({
        subject: "Ship 1.4?",
        body: "Notes: Faster",
      });
    });

    it.each<[string, () => unknown, string]>([
      [
        "throws",
        () => {
          throw new Error("no report");
        },
        "no report",
      ],
      [
        "returns an empty string",
        () => "",
        'The subject of task "sign_off" has to be a non-empty string',
      ],
      ["returns a number", () => 7, 'The subject of task "sign_off" has to be a non-empty string'],
    ])(
      "fails without writing the request when its subject function %s",
      async (_label, subject, reason) => {
        testDag.task("sign_off", approval({ subject: subject as () => string }))();

        const result = await parkedWith("sign_off", { should_retry: true });

        expect(requestsOf(result, "CreateHITLDetailPayload")).toEqual([]);
        expectRetryWithoutReason(result, reason);
      },
    );

    it("fails without writing the request when its body function returns a number", async () => {
      testDag.task(
        "sign_off",
        approval({ subject: "Ship?", body: (() => 7) as unknown as () => string }),
      )();

      const result = await parkedWith("sign_off", { should_retry: true });

      expect(requestsOf(result, "CreateHITLDetailPayload")).toEqual([]);
      expectRetryWithoutReason(result, 'The body of task "sign_off" has to be a string or null');
    });

    it("resumes with the response without writing the request again", async () => {
      let rendered = 0;
      testDag.task(
        "choose",
        hitl({
          subject: () => `Pick ${++rendered}`,
          options: ["us", "eu", "apac"],
          multiple: true,
        }),
      )();
      const parked = await parkedWith("choose");
      const { next_kwargs } = parked.firstResponse!.body as {
        next_kwargs: Record<string, unknown>;
      };

      const result = await driveSupervisor(
        makeStartupDetails("choose", "test_dag", "r1", {
          next_method: "execute_complete",
          next_kwargs: { ...next_kwargs, event: answer(["eu", "apac"]) },
        }),
      );

      expect(rendered).toBe(1);
      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestTypes(result)).toEqual(["SetXCom"]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
        key: "return_value",
        task_id: "choose",
        value: {
          chosenOptions: ["eu", "apac"],
          paramsInput: {},
          respondedAt: "2026-10-08T12:30:15.123Z",
          respondedByUser: { id: "1", name: "Ada" },
          timedout: false,
        },
      });
    });

    it.each([
      ["an approval answered Approve", approval({ subject: "Go?" }), "Approve"],
      [
        "a generic choice answered Reject",
        hitl({ subject: "?", options: ["Approve", "Reject"] }),
        "Reject",
      ],
    ])("skips nothing for %s and pushes the response", async (_label, operator, chosen) => {
      testDag
        .task("decide", operator)()
        .before(testDag.task("publish", async () => {})());

      const result = await resumedWith("decide", answer([chosen]));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestTypes(result)).toEqual(["SetXCom"]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ key: "return_value" });
    });

    it("on Reject skips the tasks directly downstream and, as SkipMixin does, pushes no response", async () => {
      const decide = testDag.task("decide", approval({ subject: "Go?" }))();
      const publish = testDag.task("publish", async () => {})();
      decide.before(publish);
      publish.before(testDag.task("announce", async () => {})());

      const result = await resumedWith("decide", answer(["Reject"]));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestTypes(result)).toEqual(["SetXCom", "SkipDownstreamTasks"]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
        key: "skipmixin_key",
        value: { skipped: ["publish"] },
      });
      expect(requestsOf(result, "SkipDownstreamTasks")[0]).toMatchObject({ tasks: ["publish"] });
    });

    it("on Reject skips a task group directly downstream by its first tasks", async () => {
      const decide = testDag.task("decide", approval({ subject: "Go?" }))();
      const stage = testDag.taskGroup("stage");
      const publish = stage.task("publish", async () => {})();
      publish.before(stage.task("announce", async () => {})());
      decide.before(stage);

      const result = await resumedWith("decide", answer(["Reject"]));

      expect(requestsOf(result, "SkipDownstreamTasks")[0]).toMatchObject({
        tasks: ["stage.publish"],
      });
    });

    it("on Reject with ignoreDownstreamTriggerRules skips every task downstream", async () => {
      const decide = testDag.task(
        "decide",
        approval({ subject: "Go?", ignoreDownstreamTriggerRules: true }),
      )();
      const publish = testDag.task("publish", async () => {})();
      decide.before(publish);
      publish.before(testDag.task("announce", async () => {})());

      const result = await resumedWith("decide", answer(["Reject"]));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestTypes(result)).toEqual(["SetXCom", "SkipDownstreamTasks"]);
      expect(requestsOf(result, "SkipDownstreamTasks")[0]).toMatchObject({
        tasks: ["announce", "publish"],
      });
    });

    it("on Reject with nothing downstream pushes the response", async () => {
      testDag.task("decide", approval({ subject: "Go?" }))();

      const result = await resumedWith("decide", answer(["Reject"]));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([
        expect.objectContaining({
          key: "return_value",
          value: expect.objectContaining({ chosenOptions: ["Reject"] }),
        }),
      ]);
    });

    it("marks the response as the Dag result when Airflow says the task is one", async () => {
      testDag.task("decide", approval({ subject: "Go?" }), { returnsDagResult: true })();

      const result = await resumedWith("decide", answer(["Approve"]), { returns_dag_result: true });

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([
        expect.objectContaining({ key: "return_value", dag_result: true }),
      ]);
    });

    it("pushes no response when the task sets doXcomPush to false", async () => {
      testDag.task("decide", approval({ subject: "Go?" }), { doXcomPush: false })();

      const result = await resumedWith("decide", answer(["Approve"]));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(result.runtimeRequests).toEqual([]);
    });

    it("on Reject fails with failOnReject, before pushing anything", async () => {
      testDag.task("decide", approval({ subject: "Go?", failOnReject: true }))();

      const result = await resumedWith("decide", answer(["Reject"]));

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(result.runtimeRequests).toEqual([]);
    });

    it("succeeds with the defaults applied on timeout", async () => {
      testDag.task(
        "decide",
        approval({ subject: "Go?", defaults: "Approve", responseTimeout: 60 }),
      )();

      const result = await resumedWith("decide", answer(["Approve"], null));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
        value: { respondedByUser: null, timedout: true },
      });
    });

    it.each([
      ["retries", true, { type: "RetryTask" }],
      ["fails", false, { type: "TaskState", state: "failed" }],
    ])("%s when the timeout passes without defaults", async (_label, shouldRetry, outcome) => {
      testDag.task("decide", approval({ subject: "Go?", responseTimeout: 60 }))();

      const result = await resumedWith(
        "decide",
        { error: "no response", error_type: "timeout" },
        { should_retry: shouldRetry },
      );

      expect(result.firstResponse!.body).toMatchObject(outcome);
    });

    it("fails with Airflow's own reason when the resume error is not a timeout", async () => {
      testDag.task("decide", approval({ subject: "Go?" }))();

      const result = await resumedWith(
        "decide",
        { error: "boom", error_type: "unknown" },
        { should_retry: true },
      );

      expectRetryWithoutReason(result, "boom");
    });

    it.each<[string, Record<string, unknown>]>([
      ["an option it never offered", { event: answer(["Maybe"]) }],
      ["an unreadable response time", { event: { ...answer(["Approve"]), responded_at: "soon" } }],
      ["an unreadable responder", { event: answer(["Approve"], { id: 1 }) }],
      ["no event", {}],
    ])("fails on resume with %s", async (_label, nextKwargs) => {
      testDag.task("decide", approval({ subject: "Go?" }))();

      const result = await driveSupervisor(
        makeStartupDetails("decide", "test_dag", "r1", {
          next_method: "execute_complete",
          next_kwargs: nextKwargs,
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(result.runtimeRequests).toEqual([]);
    });

    describe("params input", () => {
      const withParams = () =>
        hitl({
          subject: "Pick",
          options: ["go"],
          params: { region: { value: "us" }, retries: { value: 3 } },
        });

      it("is pushed with the response when it answers every param", async () => {
        testDag.task("choose", withParams())();

        const result = await resumedWith(
          "choose",
          answer(["go"], undefined, { region: "eu", retries: 5 }),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
          key: "return_value",
          value: { chosenOptions: ["go"], paramsInput: { region: "eu", retries: 5 } },
        });
      });

      it.each<[string, Record<string, unknown>]>([
        ["only the timeout defaults", { region: "us", retries: 3 }],
        ["no answers when the form was not filled in", {}],
      ])("is accepted with %s", async (_label, paramsInput) => {
        testDag.task("choose", withParams())();

        const result = await resumedWith("choose", answer(["go"], undefined, paramsInput));

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      });

      it("is not checked for a task that declares no params", async () => {
        testDag.task("choose", hitl({ subject: "Pick", options: ["go"] }))();

        const result = await resumedWith("choose", answer(["go"], undefined, { region: "eu" }));

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
          value: { paramsInput: { region: "eu" } },
        });
      });

      it.each<[string, Record<string, unknown>, string]>([
        ["a param the task never declared", { region: "eu", other: 1 }, "region,other"],
        ["only some of the params", { region: "eu" }, "region"],
        ["other names than the params", { zone: "eu", retries: 5 }, "zone,retries"],
      ])("fails the task with %s", async (_label, paramsInput, received) => {
        testDag.task("choose", withParams())();

        const result = await resumedWith("choose", answer(["go"], undefined, paramsInput), {
          should_retry: true,
        });

        expectRetryWithoutReason(
          result,
          `params_input ${JSON.stringify(received.split(","))} does not match params ` +
            '["region","retries"]',
        );
        expect(result.runtimeRequests).toEqual([]);
      });
    });

    it("fails on resume with a next_method it does not know", async () => {
      testDag.task("decide", approval({ subject: "Go?" }))();

      const result = await driveSupervisor(
        makeStartupDetails("decide", "test_dag", "r1", {
          next_method: "something_else",
          next_kwargs: { event: answer(["Approve"]) },
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(result.runtimeRequests).toEqual([]);
    });

    it("fails on resume through __fail__", async () => {
      testDag.task("decide", approval({ subject: "Go?" }))();

      const result = await driveSupervisor(
        makeStartupDetails("decide", "test_dag", "r1", {
          next_method: "__fail__",
          next_kwargs: { error: "Could not resume the task", traceback: ["Traceback", "Boom"] },
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.some((r) =>
          String(r["event"]).includes("Task could not be resumed:\nTraceback\nBoom"),
        ),
      ).toBe(true);
      expect(result.logRecords.some((r) => String(r["event"]).includes("Trigger failed"))).toBe(
        false,
      );
    });

    it("resumes without pulling its inputs again, though the scheduler still binds them", async () => {
      let rendered = 0;
      const build = testDag.task("build", async () => ({ version: "1.4" }));
      testDag.task(
        "review",
        approval({
          subject: ({ report }: { report: { version: string } }) => {
            rendered += 1;
            return `Ship ${report.version}?`;
          },
          params: { amount: { value: 120 } },
        }),
      )({ report: build() });
      const bindings = [{ name: "report", kind: "xcom", task_id: "build" }];
      const parked = await parkedWith("review", { arg_bindings: bindings });
      const { next_kwargs } = parked.firstResponse!.body as {
        next_kwargs: Record<string, unknown>;
      };

      const resumed = await driveSupervisor(
        makeStartupDetails("review", "test_dag", "r1", {
          arg_bindings: bindings,
          next_method: "execute_complete",
          next_kwargs: { ...next_kwargs, event: answer(["Approve"], undefined, { amount: 80 }) },
        }),
      );

      expect(rendered).toBe(1);
      expect(requestTypes(resumed)).toEqual(["SetXCom"]);
      expect(requestsOf(resumed, "SetXCom")[0]).toMatchObject({
        value: { chosenOptions: ["Approve"], paramsInput: { amount: 80 } },
      });
    });
  });

  describe("a Dag result task", () => {
    const acceptXComs: Responder = (msgType) => (msgType === "SetXCom" ? { body: null } : null);
    const FLAGGED = { returns_dag_result: true };

    it("marks every XCom the handler writes for itself, the return value included", async () => {
      testDag.task(
        "total",
        async () => {
          await getClient().setXCom({ key: "extra", value: 1 });
          return 16;
        },
        { returnsDagResult: true },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("total", "test_dag", "r1", FLAGGED),
        acceptXComs,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([
        expect.objectContaining({ key: "extra", value: 1, dag_result: true }),
        expect.objectContaining({ key: "return_value", value: 16, dag_result: true }),
      ]);
    });

    it("marks the return value of a stub TaskHandler, which has no Dag to say so", async () => {
      bundle.register(new TaskHandler("py_dag", "summarize", async () => ({ ok: true })));

      const result = await driveSupervisor(
        makeStartupDetails("summarize", "py_dag", "r1", FLAGGED),
        acceptXComs,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([
        expect.objectContaining({ key: "return_value", value: { ok: true }, dag_result: true }),
      ]);
    });

    it.each([
      ["sends no flag", {}],
      ["sends false", { returns_dag_result: false }],
    ])("pushes an unmarked return value when Airflow %s", async (_label, tiContext) => {
      testDag.task("total", async () => 16)();

      const result = await driveSupervisor(
        makeStartupDetails("total", "test_dag", "r1", tiContext),
        acceptXComs,
      );

      const [push] = requestsOf(result, "SetXCom");
      expect(push).toMatchObject({ key: "return_value", value: 16 });
      expect(push).not.toHaveProperty("dag_result");
    });

    it("reads the flag from what Airflow sent, not from the task's own option", async () => {
      testDag.task("total", async () => 16, { returnsDagResult: true })();

      const result = await driveSupervisor(makeStartupDetails("total"), acceptXComs);

      expect(requestsOf(result, "SetXCom")[0]).not.toHaveProperty("dag_result");
    });

    it("leaves an XCom written for another task unmarked", async () => {
      testDag.task(
        "total",
        async () => {
          await getClient().setXCom({ key: "note", value: "hi", taskId: "other" });
          return 16;
        },
        { returnsDagResult: true },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("total", "test_dag", "r1", FLAGGED),
        acceptXComs,
      );

      const [note, pushed] = requestsOf(result, "SetXCom");
      expect(note).toMatchObject({ key: "note", task_id: "other" });
      expect(note).not.toHaveProperty("dag_result");
      expect(pushed).toMatchObject({ key: "return_value", dag_result: true });
    });

    it("pushes nothing when the task sets doXcomPush to false", async () => {
      testDag.task("quiet", async () => 16, { returnsDagResult: true, doXcomPush: false })();

      const result = await driveSupervisor(
        makeStartupDetails("quiet", "test_dag", "r1", FLAGGED),
        acceptXComs,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([]);
    });
  });

  describe("execution timeout", () => {
    /** A handler that waits for its signal, records why it fired, then rethrows that reason. */
    function waitForAbort(seen: { reason?: unknown }): () => Promise<never> {
      return () =>
        new Promise((_, reject) => {
          const { signal } = getContext();
          signal.addEventListener("abort", () => {
            seen.reason = signal.reason;
            reject(signal.reason as Error);
          });
        });
    }

    it("aborts the signal at the timeout and fails for retry with the timeout as the reason", async () => {
      const seen: { reason?: unknown } = {};
      testDag.task("slow", waitForAbort(seen))();

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
      );

      expect(seen.reason).toBeInstanceOf(TaskTimeoutError);
      expectRetryWithoutReason(result, "Task timed out after 0.05 seconds");
      expect(result.runtimeRequests).toEqual([
        {
          type: "SetExecutionTimeout",
          body: expect.objectContaining({ timeout_seconds: 0.05 }) as unknown,
        },
      ]);
      expect(result.logRecords.some((r) => r["event"] === "[ts-sdk.runtime] Task timed out")).toBe(
        true,
      );
      // Its outcome is reported, so nothing the task left running keeps the process alive.
      expect(result.exitCodes).toEqual([0]);
    });

    it("fails without retry when the task has none left", async () => {
      testDag.task("slow", waitForAbort({}))();

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", { execution_timeout: 0.05 }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("does not let a handler that returns after the timeout succeed or push its result", async () => {
      testDag.task("returns_late", async () => {
        const { signal } = getContext();
        await new Promise((resolve) => signal.addEventListener("abort", resolve));
        return "too late";
      })();

      const result = await driveSupervisor(
        makeStartupDetails("returns_late", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "RetryTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([]);
    });

    it("succeeds as before when the handler finishes in time", async () => {
      testDag.task("quick", async () => "fast")();

      const result = await driveSupervisor(
        makeStartupDetails("quick", "test_dag", "r1", { execution_timeout: 5 }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(result.runtimeRequests.map((r) => r.type)).toEqual(["SetExecutionTimeout", "SetXCom"]);
      expect(result.exitCodes).toEqual([]);
    });

    it.each([
      ["no", {}],
      ["a zero", { execution_timeout: 0 }],
    ])(
      "neither times the handler nor sends the supervisor a timeout for %s timeout",
      async (_, ctx) => {
        let signal: AbortSignal | undefined;
        testDag.task("untimed", async () => {
          signal = getContext().signal;
        })();

        const result = await driveSupervisor(makeStartupDetails("untimed", "test_dag", "r1", ctx));

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(result.runtimeRequests).toEqual([]);
        expect(signal!.aborted).toBe(false);
      },
    );

    it("fails a task whose timeout has already passed without running it", async () => {
      let ran = false;
      testDag.task("late_start", async () => {
        ran = true;
      })();

      const result = await driveSupervisor(
        makeStartupDetails("late_start", "test_dag", "r1", {
          execution_timeout: -1,
          should_retry: true,
        }),
      );

      expect(ran).toBe(false);
      expectRetryWithoutReason(
        result,
        "Task not run: its execution timeout is negative (-1 seconds)",
      );
    });

    it("still enforces the timeout when the supervisor rejects SetExecutionTimeout", async () => {
      testDag.task("slow", waitForAbort({}))();

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", { execution_timeout: 0.05 }),
        (msgType) =>
          msgType === "SetExecutionTimeout"
            ? { body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } }
            : null,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.some(
          (r) => r["event"] === "[ts-sdk.runtime] Supervisor did not take SetExecutionTimeout",
        ),
      ).toBe(true);
    });

    it("still enforces the timeout when SetExecutionTimeout cannot be sent", async () => {
      const request = CommChannel.prototype.request;
      vi.spyOn(CommChannel.prototype, "request").mockImplementation(function (
        this: CommChannel,
        body,
        opts,
      ) {
        return (body as { type?: string }).type === "SetExecutionTimeout"
          ? Promise.reject(new Error("Response timed out: no response"))
          : request.call(this, body, opts);
      });
      testDag.task("slow", waitForAbort({}))();

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", { execution_timeout: 0.05 }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.find(
          (r) => r["event"] === "[ts-sdk.runtime] Could not send SetExecutionTimeout",
        ),
      ).toMatchObject({ error: "Response timed out: no response" });
    });

    it("reports the timeout at once when the supervisor's SIGTERM comes during cleanup", async () => {
      testDag.task("ignores_signal", async () => {
        // Past the timeout, as the supervisor's SIGTERM is.
        setTimeout(() => process.emit("SIGTERM"), 100);
        await new Promise((resolve) => setTimeout(resolve, 60_000).unref());
      })();
      const started = Date.now();

      const result = await driveSupervisor(
        makeStartupDetails("ignores_signal", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
      );

      expect(Date.now() - started).toBeLessThan(5000);
      expectRetryWithoutReason(result, "Task timed out after 0.05 seconds");
      // The handler is still waiting, but the process does not wait for it.
      expect(result.exitCodes).toEqual([0]);
    });

    it("exits non-zero after a timeout whose outcome cannot be sent", async () => {
      vi.spyOn(CommChannel.prototype, "sendResponse").mockRejectedValue(
        new Error("Comm channel closed"),
      );
      testDag.task("slow", waitForAbort({}))();

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", { execution_timeout: 0.05 }),
      );

      expect(result.firstResponse).toBeNull();
      // The supervisor reads exit 0 without an outcome as success.
      expect(result.exitCodes).toEqual([1]);
    });

    it("keeps reporting SIGTERM, not a timeout, when Airflow stops the task first", async () => {
      testDag.task("stopped", async () => {
        const { signal } = getContext();
        process.emit("SIGTERM");
        throw signal.reason as Error;
      })();

      const result = await driveSupervisor(
        makeStartupDetails("stopped", "test_dag", "r1", {
          execution_timeout: 5,
          should_retry: true,
        }),
      );

      expectRetryWithoutReason(result, "Task aborted by SIGTERM");
    });

    it("times an operator too, stopping triggerDagRun's wait for the run", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, pokeInterval: 60 }),
        { taskId: "trigger" },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
        (msgType) =>
          msgType === "TriggerDagRun"
            ? { body: { type: "OKResponse", ok: true } }
            : msgType === "GetDagRunState"
              ? { body: { type: "DagRunStateResult", state: "running" } }
              : null,
      );

      expectRetryWithoutReason(result, "Task timed out after 0.05 seconds");
      expect(result.runtimeRequests[0]!.type).toBe("SetExecutionTimeout");
      expect(
        result.logRecords.find((r) => r["event"] === "[ts-sdk.runtime] Task timed out"),
      ).toMatchObject({ task_id: "trigger", stack: expect.any(String) as unknown });
    });
  });

  describe("task loops", () => {
    type Metrics = { estimate: number; error: number };

    /** `TIRunContext.loop` as the API server sends it, for iteration `index` of `refine`. */
    function loopContext(index: number, overrides: Record<string, unknown> = {}) {
      return {
        node_id: "refine",
        index,
        max_iterations: 3,
        terminal_task_id: "refine.evaluate",
        terminal_is_mapped: false,
        region_id: "0192f0c0-0000-7000-8000-000000000001",
        trajectory: 0,
        ...overrides,
      };
    }

    /** ADR-0003's example, with the handlers observed through `seen`. */
    function declareRefine(seen: { loop?: LoopContext; history?: XComSequence<Metrics> }) {
      const refine = testDag.taskGroup("refine");
      const improve = refine.task(async function improve(): Promise<number> {
        seen.loop = await getLoop();
        const estimate = seen.loop.getPrevious<Metrics>()?.estimate ?? 1.0;
        return (estimate + 2.0 / estimate) / 2.0;
      });
      const evaluate = refine.task(async function evaluate({
        estimate,
      }: {
        estimate: number;
      }): Promise<Metrics> {
        return { estimate, error: Math.abs(estimate * estimate - 2) };
      });
      async function accurateEnough({ result }: { result: Metrics }) {
        seen.loop = await getLoop();
        return { stop: result.error < 1e-3, reason: `error ${result.error.toExponential(1)}` };
      }
      const report = testDag.task(async function report({
        history,
      }: {
        history: XComSequence<Metrics>;
      }) {
        seen.history = history;
        const last = await history.at(-1);
        return { iterations: await history.length(), last, all: await history.slice() };
      });
      const evaluated = evaluate({ estimate: improve() });
      const loop = refine.loop(accurateEnough, { result: evaluated }, { maxIterations: 3 });
      report({ history: loop.all(evaluated) });
    }

    it("hands a body task its iteration and the previous terminal result", async () => {
      const seen: { loop?: LoopContext } = {};
      declareRefine(seen);
      const responder: Responder = (msgType, body) =>
        msgType === "GetXCom"
          ? {
              body: { type: "XComResult", key: body["key"], value: { estimate: 1.5, error: 0.25 } },
            }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("refine.improve", "test_dag", "r1", { loop: loopContext(2) }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen.loop).toMatchObject({ index: 2, maxIterations: 3 });
      expect(seen.loop!.getPrevious()).toEqual({ estimate: 1.5, error: 0.25 });
      // The previous iteration is the existing call with previous_iteration set, of the terminal.
      expect(requestsOf(result, "GetXCom")).toEqual([
        expect.objectContaining({
          task_id: "refine.evaluate",
          key: "return_value",
          map_index: null,
          previous_iteration: true,
        }),
      ]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value: (1.5 + 2 / 1.5) / 2 });
    });

    it("reads nothing for the previous result of the first iteration", async () => {
      const seen: { loop?: LoopContext } = {};
      declareRefine(seen);

      const result = await driveSupervisor(
        makeStartupDetails("refine.improve", "test_dag", "r1", { loop: loopContext(1) }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen.loop!.getPrevious()).toBeNull();
      expect(requestsOf(result, "GetXCom")).toEqual([]);
    });

    it("hands getLoop() to the handler of a Python Dag's stub task in a loop body", async () => {
      let loop: LoopContext | undefined;
      bundle.register(
        new TaskHandler("py_dag", "refine.improve", async () => {
          loop = await getLoop();
          return loop.getPrevious<number>();
        }),
      );
      const responder: Responder = (msgType, body) =>
        msgType === "GetXCom"
          ? { body: { type: "XComResult", key: body["key"], value: 1.5 } }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("refine.improve", "py_dag", "r1", { loop: loopContext(2) }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(loop).toMatchObject({ index: 2, maxIterations: 3 });
      expect(requestsOf(result, "GetXCom")).toEqual([
        expect.objectContaining({
          dag_id: "py_dag",
          task_id: "refine.evaluate",
          previous_iteration: true,
        }),
      ]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ dag_id: "py_dag", value: 1.5 });
    });

    it("hands a stub task in a loop body its upstream's value and the previous result", async () => {
      let seen: unknown;
      bundle.register(
        new TaskHandler("py_dag", "refine.evaluate", async ({ seed }: { seed: number }) => {
          const previous = (await getLoop()).getPrevious<number>();
          seen = { seed, previous };
          return seed;
        }),
      );
      const responder: Responder = (msgType, body) =>
        msgType === "GetXCom"
          ? {
              body: {
                type: "XComResult",
                key: body["key"],
                value: body["previous_iteration"] === true ? 1.5 : 2.5,
              },
            }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("refine.evaluate", "py_dag", "r1", {
          loop: loopContext(2),
          arg_bindings: [{ name: "seed", kind: "xcom", task_id: "refine.draft" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen).toEqual({ seed: 2.5, previous: 1.5 });
      // The upstream in the loop reads as this iteration's one value, the terminal's previous result as
      // the same call with previous_iteration set.
      const reads = requestsOf(result, "GetXCom");
      expect(reads).toHaveLength(2);
      expect(reads[0]).toMatchObject({ dag_id: "py_dag", task_id: "refine.draft" });
      expect(reads[0]).not.toHaveProperty("previous_iteration");
      expect(reads[1]).toMatchObject({
        dag_id: "py_dag",
        task_id: "refine.evaluate",
        previous_iteration: true,
      });
    });

    it("hands a stub task outside the loop every iteration of a body task as a sequence", async () => {
      let history: XComSequence<number> | undefined;
      bundle.register(
        new TaskHandler(
          "py_dag",
          "report",
          async ({ history: all }: { history: XComSequence<number> }) => {
            history = all;
            return (await all.slice()).reduce((sum, value) => sum + value, 0);
          },
        ),
      );
      const responder: Responder = (msgType) =>
        msgType === "GetXComSequenceSlice"
          ? { body: { type: "XComSequenceSliceResult", root: [1, 2, 3] } }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("report", "py_dag", "r1", {
          arg_bindings: [{ name: "history", kind: "sequence", task_id: "refine.evaluate" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(history).toBeInstanceOf(LazyXComSequence);
      // A single-value read of a loop task from outside the loop is refused by the server.
      expect(requestsOf(result, "GetXCom")).toEqual([]);
      expect(requestsOf(result, "GetXComSequenceSlice")).toEqual([
        expect.objectContaining({
          dag_id: "py_dag",
          task_id: "refine.evaluate",
          key: "return_value",
        }),
      ]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ dag_id: "py_dag", value: 6 });
    });

    it("reads a mapped terminal's previous result as a sequence", async () => {
      let previous: unknown;
      const group = testDag.taskGroup("refine");
      group.task(async function evaluate() {
        previous = (await getLoop()).getPrevious();
        return (await getLoop()).getPrevious<XComSequence<number>>()!.length();
      })();
      group.loop({ maxIterations: 3 });
      const responder: Responder = (msgType) =>
        msgType === "GetXComCount"
          ? { body: { type: "XComCountResponse", len: 4 } }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("refine.evaluate", "test_dag", "r1", {
          loop: loopContext(2, { terminal_is_mapped: true }),
        }),
        responder,
      );

      expect(previous).toBeInstanceOf(LazyXComSequence);
      expect(requestsOf(result, "GetXCom")).toEqual([]);
      expect(requestsOf(result, "GetXComCount")).toEqual([
        expect.objectContaining({ task_id: "refine.evaluate", previous_iteration: true }),
      ]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value: 4 });
    });

    it("sends the gate's decision on SucceedTask and pushes no return value", async () => {
      const seen: { loop?: LoopContext } = {};
      declareRefine(seen);
      const responder: Responder = (msgType, body) =>
        msgType === "GetXCom"
          ? {
              body: { type: "XComResult", key: body["key"], value: { estimate: 1.4, error: 0.04 } },
            }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("refine.accurateEnough", "test_dag", "r1", {
          loop: loopContext(1),
          arg_bindings: [{ name: "result", kind: "xcom", task_id: "refine.evaluate" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        loop_decision: { stop: false, reason: "error 4.0e-2" },
      });
      // Inside the loop the terminal reads as this iteration's one value.
      expect(requestsOf(result, "GetXCom")[0]).toMatchObject({ task_id: "refine.evaluate" });
      expect(requestsOf(result, "GetXCom")[0]).not.toHaveProperty("previous_iteration");
      expect(requestsOf(result, "SetXCom")).toEqual([]);
      expect(seen.loop).toMatchObject({ index: 1 });
      const logged = result.logRecords.find(
        (r) => r["event"] === "[ts-sdk.runtime] Loop iteration 1: continue",
      );
      expect(logged).toMatchObject({ index: 1, max_iterations: 3, reason: "error 4.0e-2" });
    });

    it.each([
      [1, false],
      [3, true],
    ])(
      "decides the gate of a fixed-count loop by counting, at iteration %i stop=%s",
      async (index, stop) => {
        const poll = testDag.taskGroup("poll");
        poll.task("check", async () => true)();
        poll.loop({ maxIterations: 3 });

        const result = await driveSupervisor(
          makeStartupDetails("poll.__loop_gate", "test_dag", "r1", {
            loop: loopContext(index, { node_id: "poll", terminal_task_id: "poll.check" }),
          }),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "SucceedTask",
          loop_decision: { stop },
        });
        const body = result.firstResponse!.body as { loop_decision: object };
        expect(body.loop_decision).not.toHaveProperty("reason");
        expect(result.runtimeRequests).toEqual([]);
      },
    );

    it.each([
      ["a boolean", async () => false, undefined],
      ["a decision with a reason", async () => ({ stop: false, reason: "still 0.4" }), "still 0.4"],
    ])(
      "fails the gate without a retry for %s to continue at the bound",
      async (_label, until, reason) => {
        const group = testDag.taskGroup("g");
        const leaf = group.task("leaf", async () => 1)();
        group.loop(until, { value: leaf } as never, { maxIterations: 3 });

        const result = await driveSupervisor(
          makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
            loop: loopContext(3, { node_id: "g", terminal_task_id: "g.leaf" }),
            arg_bindings: [{ name: "value", kind: "literal", value: 1 }],
            should_retry: true,
          }),
        );

        // The decision goes with the failure so core keeps the reason, as Python's does.
        expect(result.firstResponse!.body).toMatchObject({
          type: "TaskState",
          state: "failed",
          loop_decision: { stop: false, ...(reason !== undefined && { reason }) },
        });
        const failure = result.logRecords.find(
          (r) => r["event"] === "[ts-sdk.runtime] Task failed",
        );
        expect(failure?.["error"]).toBe(
          `Loop condition remained false at max_iterations=3${reason === undefined ? "" : `: ${reason}`}`,
        );
      },
    );

    it("succeeds a gate that stops at the bound", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1)();
      group.loop(async () => ({ stop: true }), {}, { maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(3, { node_id: "g", terminal_task_id: "g.leaf" }),
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        loop_decision: { stop: true },
      });
    });

    it("passes a long reason on whole, for the supervisor to cut to core's limit", async () => {
      const reason = "é".repeat(300);
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1)();
      group.loop(async () => ({ stop: true, reason }), {}, { maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        loop_decision: { stop: true, reason },
      });
    });

    it.each([
      ["a number", 1, /must return a boolean or \{ stop, reason \}, not the number 1/],
      ["nothing", undefined, /must return a boolean or \{ stop, reason \}, not undefined$/],
      [
        "a non-boolean stop",
        { stop: "yes" },
        /stop of a loop decision must be a boolean, not the string/,
      ],
      [
        "a non-string reason",
        { stop: true, reason: 3 },
        /reason of a loop decision must be a string/,
      ],
      ["a NUL", { stop: true, reason: "a\u0000b" }, /cannot hold a NUL character or a lone/],
      ["a lone surrogate", { stop: true, reason: "\uD800" }, /or a lone surrogate/],
    ])("fails the gate without a retry for %s", async (_label, returned, message) => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1)();
      group.loop(async () => returned as never, {}, { maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
          should_retry: true,
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      const failure = result.logRecords.find((r) => r["event"] === "[ts-sdk.runtime] Task failed");
      expect(String(failure?.["error"])).toMatch(message);
    });

    it("treats a bare boolean and an empty reason as a decision with no reason", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1)();
      group.loop(async () => ({ stop: true, reason: "" }), {}, { maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
        }),
      );

      expect((result.firstResponse!.body as Record<string, unknown>)["loop_decision"]).toEqual({
        stop: true,
      });
    });

    it("retries a gate whose until handler throws, as any task", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1)();
      group.loop(
        async () => {
          throw new Error("cannot decide");
        },
        {},
        { maxIterations: 3 },
      );

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
          should_retry: true,
        }),
      );

      expectRetryWithoutReason(result, "cannot decide");
    });

    it("logs what a throwing until handler was called with, in the one failure record", async () => {
      const group = testDag.taskGroup("g");
      const leaf = group.task("leaf", async () => 1)();
      group.loop(
        async ({ value }: { value: number }) => {
          throw new Error(`cannot decide on ${value}`);
        },
        { value: leaf },
        { maxIterations: 3 },
      );

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
          arg_bindings: [{ name: "value", kind: "literal", value: 7 }],
        }),
      );

      const failures = result.logRecords.filter(
        (r) => r["event"] === "[ts-sdk.runtime] Task failed",
      );
      expect(failures).toHaveLength(1);
      expect(failures[0]).toMatchObject({
        task_id: "g.__loop_gate",
        error: "cannot decide on 7",
        stack: expect.any(String),
        bound_args: ["value"],
      });
    });

    it("logs a gate whose arguments cannot be bound as a handler's are", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1)();
      group.loop(async () => true, {}, { maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
          arg_bindings: [
            { name: "region_code", kind: "literal", value: "uk" },
            { name: "regionCode", kind: "literal", value: "de" },
          ],
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(result.logRecords).toContainEqual(
        expect.objectContaining({
          event: "[ts-sdk.runtime] Cannot bind this task's call arguments",
          error: expect.stringContaining('both fold to "regioncode"'),
        }),
      );
    });

    it("retries a task of a Dag that cannot be read, as a task that exits with an error", async () => {
      const group = testDag.taskGroup("g");
      group.loop({ maxIterations: 2, taskId: "leaf" });
      group.task("leaf", async () => 1)();

      const result = await driveSupervisor(
        makeStartupDetails("g.leaf", "test_dag", "r1", { should_retry: true }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "RetryTask" });
      expect(result.logRecords).toContainEqual(
        expect.objectContaining({
          event: "[ts-sdk.runtime] Task failed",
          error: expect.stringContaining('The gate of Loop "g" cannot be added'),
          stack: expect.any(String),
        }),
      );
    });

    it("lists a loop's gate among the tasks it registered", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1)();
      group.loop({ maxIterations: 2 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
        }),
      );

      const started = result.logRecords.find(
        (r) => r["event"] === "[ts-sdk.runtime] Coordinator runtime started",
      );
      expect(started!["registered_tasks"]).toMatchObject({
        test_dag: ["g.leaf", "g.__loop_gate"],
      });
    });

    it("fails a gate Airflow ran with no loop context, without a retry", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1)();
      group.loop({ maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", { should_retry: true }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("hands a gate every iteration of a task in another loop", async () => {
      let seen: number | undefined;
      const first = testDag.taskGroup("first");
      const produced = first.task("produce", async (): Promise<number> => 1)();
      const firstLoop = first.loop({ maxIterations: 2 });
      const second = testDag.taskGroup("second");
      second.task("work", async () => 1)();
      second.loop(
        async ({ history }: { history: XComSequence<number> }) => {
          seen = await history.length();
          return true;
        },
        { history: firstLoop.all(produced) },
        { maxIterations: 2 },
      );
      const responder: Responder = (msgType) =>
        msgType === "GetXComCount"
          ? { body: { type: "XComCountResponse", len: 2 } }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("second.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "second", terminal_task_id: "second.work" }),
          arg_bindings: [{ name: "history", kind: "sequence", task_id: "first.produce" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        loop_decision: { stop: true },
      });
      expect(seen).toBe(2);
      expect(requestsOf(result, "GetXCom")).toEqual([]);
    });

    it("pushes a returned sequence as the values it holds, as Python's serde does", async () => {
      const work = testDag.taskGroup("work");
      const produced = work.task("produce", async (): Promise<number> => 1)();
      const loop = work.loop({ maxIterations: 2 });
      testDag.task("keep", async ({ history }: { history: XComSequence<number> }) => ({
        history,
      }))({ history: loop.all(produced) });
      const responder: Responder = (msgType) =>
        msgType === "GetXComSequenceSlice"
          ? { body: { type: "XComSequenceSliceResult", root: [3, 4] } }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("keep", "test_dag", "r1", {
          arg_bindings: [{ name: "history", kind: "sequence", task_id: "work.produce" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value: { history: [3, 4] } });
    });

    const HITL_CREATED = { body: { type: "HITLDetailRequestResult", ti_id: "ti-1" } };

    it("hands an operator task outside the loop every iteration of a body task", async () => {
      const work = testDag.taskGroup("work");
      const produced = work.task("produce", async (): Promise<number> => 1)();
      const loop = work.loop({ maxIterations: 2 });
      testDag.task(
        "sign_off",
        approval({
          subject: async ({ history }: { history: XComSequence<number> }) =>
            `Ship after ${await history.length()} runs?`,
        }),
      )({ history: loop.all(produced) });
      const responder: Responder = (msgType) => {
        if (msgType === "GetXComCount") return { body: { type: "XComCountResponse", len: 2 } };
        if (msgType === "CreateHITLDetailPayload") return HITL_CREATED;
        return { body: null };
      };

      const result = await driveSupervisor(
        makeStartupDetails("sign_off", "test_dag", "r1", {
          arg_bindings: [{ name: "history", kind: "sequence", task_id: "work.produce" }],
        }),
        responder,
      );

      expect(requestsOf(result, "CreateHITLDetailPayload")[0]).toMatchObject({
        subject: "Ship after 2 runs?",
      });
      expect(requestsOf(result, "GetXCom")).toEqual([]);
    });

    it("lets an operator task in a loop body read its loop", async () => {
      const review = testDag.taskGroup("review");
      review.task(
        "check",
        approval({ subject: async () => `Iteration ${(await getLoop()).index}?` }),
      )();
      review.loop({ maxIterations: 3 });
      const responder: Responder = (msgType) =>
        msgType === "CreateHITLDetailPayload" ? HITL_CREATED : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("review.check", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "review", terminal_task_id: "review.check" }),
        }),
        responder,
      );

      expect(requestsOf(result, "CreateHITLDetailPayload")[0]).toMatchObject({
        subject: "Iteration 1?",
      });
    });

    it("hands a task outside the loop every iteration of a body task, read on demand", async () => {
      const seen: { history?: XComSequence<Metrics> } = {};
      declareRefine(seen);
      const values = [
        { estimate: 1.5, error: 0.25 },
        { estimate: 1.4167, error: 0.007 },
      ];
      const responder: Responder = (msgType, body) => {
        if (msgType === "GetXComCount") return { body: { type: "XComCountResponse", len: 2 } };
        if (msgType === "GetXComSequenceItem") {
          const offset = body["offset"] as number;
          return {
            body: { type: "XComSequenceIndexResult", root: values.at(offset) },
          };
        }
        if (msgType === "GetXComSequenceSlice") {
          return { body: { type: "XComSequenceSliceResult", root: values } };
        }
        return { body: null };
      };

      const result = await driveSupervisor(
        makeStartupDetails("report", "test_dag", "r1", {
          arg_bindings: [{ name: "history", kind: "sequence", task_id: "refine.evaluate" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
        value: { iterations: 2, last: values[1], all: values },
      });
      // A plain GetXCom of a loop task from outside the loop is refused by the server.
      expect(requestsOf(result, "GetXCom")).toEqual([]);
      expect(requestsOf(result, "GetXComCount")).toEqual([
        expect.objectContaining({
          task_id: "refine.evaluate",
          key: "return_value",
          previous_iteration: false,
        }),
      ]);
      expect(requestsOf(result, "GetXComSequenceItem")[0]).toMatchObject({ offset: -1 });
      expect(requestsOf(result, "GetXComSequenceSlice")[0]).toMatchObject({
        start: null,
        stop: null,
        step: null,
      });
    });

    it("hands a task outside the loop every instance of a mapped body task, iteration by iteration", async () => {
      let seen: unknown;
      const group = testDag.taskGroup("body");
      const produce = group.task("produce", async (): Promise<number[]> => [1, 2])();
      const double = group
        .task("double", async ({ n }: { n: number }) => n * 2)
        .expand({ n: produce });
      const loop = group.loop({ maxIterations: 2 });
      testDag.task("total", async ({ values }: { values: XComSequence<number> }) => {
        seen = values;
        return (await values.slice()).reduce((sum, value) => sum + value, 0);
      })({ values: loop.all(double) });
      // Two iterations of two instances, in iteration order and then map index order.
      const doubled = [2, 4, 2, 4];
      const responder: Responder = (msgType) => {
        if (msgType === "GetXComCount") return { body: { type: "XComCountResponse", len: 4 } };
        if (msgType === "GetXComSequenceSlice") {
          return { body: { type: "XComSequenceSliceResult", root: doubled } };
        }
        return { body: null };
      };

      const result = await driveSupervisor(
        makeStartupDetails("total", "test_dag", "r1", {
          arg_bindings: [{ name: "values", kind: "sequence", task_id: "body.double" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen).toBeDefined();
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value: 12 });
      expect(requestsOf(result, "GetXCom")).toEqual([]);
      expect(requestsOf(result, "GetXComSequenceSlice")[0]).toMatchObject({
        task_id: "body.double",
        key: "return_value",
      });
    });

    it("binds what the wire says, not what the Dag's all() recorded", async () => {
      let seen: unknown;
      const group = testDag.taskGroup("g");
      const leaf = group.task("leaf", async () => 1)();
      const loop = group.loop({ maxIterations: 2 });
      testDag.task("collect", async ({ all }: { all: XComSequence<number> }) => {
        seen = all;
      })({ all: loop.all(leaf) });
      const responder: Responder = (msgType, body) =>
        msgType === "GetXCom"
          ? { body: { type: "XComResult", key: body["key"], value: 7 } }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("collect", "test_dag", "r1", {
          arg_bindings: [{ name: "all", kind: "xcom", task_id: "g.leaf" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen).toBe(7);
      expect(requestsOf(result, "GetXComSequenceSlice")).toEqual([]);
    });

    it("iterates a sequence, and reports an index past its end", async () => {
      const seen: { history?: XComSequence<number> } = {};
      const group = testDag.taskGroup("g");
      const leaf = group.task("leaf", async () => 1)();
      const loop = group.loop({ maxIterations: 2 });
      testDag.task("collect", async ({ all }: { all: XComSequence<number> }) => {
        seen.history = all;
        const read: number[] = [];
        for await (const value of all) read.push(value);
        await all.length();
        await all.length();
        await expect(all.at(5)).rejects.toThrow(/has no value at index 5/);
        await expect(all.at(0.5)).rejects.toThrow(RangeError);
        await expect(all.slice(0.5)).rejects.toThrow(RangeError);
        return read;
      })({ all: loop.all(leaf) });
      const responder: Responder = (msgType, body) => {
        if (msgType === "GetXComCount") return { body: { type: "XComCountResponse", len: 2 } };
        if (msgType === "GetXComSequenceSlice") {
          return { body: { type: "XComSequenceSliceResult", root: [0, 10] } };
        }
        if (msgType === "GetXComSequenceItem") {
          const offset = body["offset"] as number;
          return offset < 2
            ? { body: { type: "XComSequenceIndexResult", root: offset * 10 } }
            : { body: { type: "ErrorResponse", error: "XCOM_NOT_FOUND", detail: { offset } } };
        }
        return { body: null };
      };

      const result = await driveSupervisor(
        makeStartupDetails("collect", "test_dag", "r1", {
          arg_bindings: [{ name: "all", kind: "sequence", task_id: "g.leaf" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value: [0, 10] });
      // Iterating reads every value with one call, not one per value.
      expect(requestsOf(result, "GetXComSequenceSlice")).toHaveLength(1);
      // The length is asked for once however often the sequence is read.
      expect(requestsOf(result, "GetXComCount")).toHaveLength(1);
    });

    it("throws from getLoop() in a task outside any loop", async () => {
      let error: unknown;
      testDag.task("plain", async () => {
        error = await getLoop().catch((err: unknown) => err);
      })();

      await driveSupervisor(makeStartupDetails("plain"));

      expect(String(error)).toMatch(/task "plain" of Dag "test_dag", which is not in a loop/);
    });
  });
  describe("mapped tasks", () => {
    const resolved = (...bindings: Record<string, unknown>[]) => ({
      type: "ArgBindingsResult",
      bindings,
    });
    const literalOf = (name: string, value: unknown, extra: Record<string, unknown> = {}) => ({
      name,
      kind: "literal",
      value,
      ...extra,
    });

    /** The startup details of one instance of a mapped task, whose stored bindings are `param`s. */
    function mappedDetails(
      taskId: string,
      mapIndex: number,
      bindings: Record<string, unknown>[],
      tiContext: Record<string, unknown> = {},
    ): unknown {
      const details = makeStartupDetails(taskId, "test_dag", "r1", {
        arg_bindings: bindings,
        ...tiContext,
      }) as { ti: { map_index: number } };
      details.ti.map_index = mapIndex;
      return details;
    }

    function declareMeasure(onRun: (args: unknown) => void = () => undefined) {
      const src = testDag.task("src", async (): Promise<string[]> => [" a ", "b"])();
      testDag
        .task("measure", async (args: { path: string; bucket: string }) => {
          onRun(args);
          return args.path.length;
        })
        .partial({ bucket: "raw" })
        .expand({ path: src.map((path) => path.trim()) });
    }

    const PARAMS = [
      { name: "bucket", kind: "param" },
      { name: "path", kind: "param" },
    ];

    it("asks the supervisor to resolve the instance and binds what it answers", async () => {
      let seen: unknown;
      declareMeasure((args) => (seen = { ...(args as object) }));
      const responder: Responder = (msgType) =>
        msgType === "ResolveArgBindings"
          ? {
              body: resolved(
                literalOf("bucket", "raw"),
                // The element before the function, which the runtime applies itself.
                literalOf("path", " a ", { apply_map: true }),
              ),
            }
          : null;

      const result = await driveSupervisor(mappedDetails("measure", 0, PARAMS), responder);

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen).toEqual({ bucket: "raw", path: "a" });
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value: 1 });
      expect(requestsOf(result, "ResolveArgBindings")).toHaveLength(1);
    });

    it("lets an instance label itself and read the size of its expansion", async () => {
      let seen: unknown;
      const src = testDag.task("src", async (): Promise<string[]> => [" a ", "b"])();
      testDag
        .task("label", async ({ path }: { path: string }) => {
          await getClient().setRenderedMapIndex(path);
          seen = {
            mapIndex: getContext().ti.mapIndex,
            expandedTiCount: getContext().ti.expandedTiCount,
          };
        })
        .expand({ path: src });
      const responder: Responder = (msgType) =>
        msgType === "ResolveArgBindings" ? { body: resolved(literalOf("path", "b")) } : null;

      const result = await driveSupervisor(
        mappedDetails("label", 1, [{ name: "path", kind: "param" }], { expanded_ti_count: 2 }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(result.firstResponse!.body).not.toHaveProperty("rendered_map_index");
      expect(seen).toEqual({ mapIndex: 1, expandedTiCount: 2 });
      expect(requestsOf(result, "SetRenderedMapIndex")).toEqual([
        { type: "SetRenderedMapIndex", rendered_map_index: "b" },
      ]);
    });

    it.each([
      ["fails", false, { type: "TaskState", state: "failed" }],
      ["asks for a retry", true, { type: "RetryTask" }],
    ])(
      "sends the label before the instance %s and leaves it off the final message",
      async (_label, shouldRetry, expected) => {
        testDag.task("label_then_throw", async () => {
          await getClient().setRenderedMapIndex("b");
          throw new Error("boom");
        })();

        const result = await driveSupervisor(
          makeStartupDetails("label_then_throw", "test_dag", "r1", { should_retry: shouldRetry }),
        );

        expect(result.firstResponse!.body).toMatchObject(expected);
        expect(result.firstResponse!.body).not.toHaveProperty("rendered_map_index");
        expect(requestsOf(result, "SetRenderedMapIndex")).toEqual([
          { type: "SetRenderedMapIndex", rendered_map_index: "b" },
        ]);
      },
    );

    it("sends each label an instance sets, in order", async () => {
      testDag.task("relabel", async () => {
        await getClient().setRenderedMapIndex("first");
        await getClient().setRenderedMapIndex("second");
      })();

      const result = await driveSupervisor(makeStartupDetails("relabel"));

      expect(requestsOf(result, "SetRenderedMapIndex")).toEqual([
        { type: "SetRenderedMapIndex", rendered_map_index: "first" },
        { type: "SetRenderedMapIndex", rendered_map_index: "second" },
      ]);
    });

    it("gives a task that is not mapped a null expandedTiCount", async () => {
      let seen: unknown = "unset";
      testDag.task("plain", async () => {
        seen = getContext().ti.expandedTiCount;
      })();

      const result = await driveSupervisor(makeStartupDetails("plain"));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen).toBeNull();
    });

    it("sends its serialized Dag, whose stored bindings are the ones the task was given", async () => {
      declareMeasure();
      const responder: Responder = (msgType) =>
        msgType === "ResolveArgBindings"
          ? { body: resolved(literalOf("bucket", "raw"), literalOf("path", "a")) }
          : null;

      const result = await driveSupervisor(mappedDetails("measure", 1, PARAMS), responder);

      const document = requestsOf(result, "ResolveArgBindings")[0]!["dag"] as {
        __version: number;
        dag: {
          dag_id: string;
          tasks: { __var: { task_id: string; _arg_bindings?: unknown; _is_mapped?: boolean } }[];
          task_group: { children: Record<string, unknown> };
        };
      };
      const dag = document.dag;
      expect(document.__version).toBe(SERIALIZATION_VERSION);
      const measure = dag.tasks.find(({ __var }) => __var.task_id === "measure")!.__var;
      expect(dag.dag_id).toBe("test_dag");
      expect(dag.tasks.map(({ __var }) => __var.task_id)).toEqual(["src", "measure"]);
      expect(measure._is_mapped).toBe(true);
      expect(measure._arg_bindings).toEqual(PARAMS);
      expect(Object.keys(dag.task_group.children)).toEqual(["src", "measure"]);
    });

    it("spreads an expandKwargs dict into the arguments beside the partial ones", async () => {
      let seen: unknown;
      testDag
        .task("sized", async (args: { path: string; bucket: string; min?: number }) => {
          seen = { ...args };
        })
        .partial({ bucket: "raw" })
        .expandKwargs([{ path: "a.csv" }, { path: "bb.csv", min: 10 }]);
      const responder: Responder = (msgType) =>
        msgType === "ResolveArgBindings"
          ? {
              body: resolved(
                literalOf("bucket", "raw"),
                literalOf("**", { path: "bb.csv", min: 10 }, { spread: true }),
              ),
            }
          : null;

      const result = await driveSupervisor(
        mappedDetails("sized", 1, [{ name: "bucket", kind: "param" }, { kind: "kwargs" }]),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen).toEqual({ bucket: "raw", path: "bb.csv", min: 10 });
    });

    it("applies the functions an expandKwargs source builds its dicts with", async () => {
      let seen: unknown;
      const src = testDag.task("src", async (): Promise<string[]> => [" a "])();
      testDag
        .task("locate", async (args: { path: string }) => {
          seen = { ...args };
        })
        .expandKwargs(src.map((path) => ({ path: path.trim() })));
      const responder: Responder = (msgType) =>
        msgType === "ResolveArgBindings"
          ? {
              body: resolved(literalOf("**", " a ", { spread: true, apply_map: true })),
            }
          : null;

      const result = await driveSupervisor(
        mappedDetails("locate", 0, [{ kind: "kwargs" }]),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen).toEqual({ path: "a" });
    });

    it.each([
      ["skip", { type: "TaskState", state: "skipped" }],
      ["fail", { type: "RetryTask" }],
      ["fail_without_retry", { type: "TaskState", state: "failed" }],
    ])("ends the instance as %s when the sidecar says so", async (outcome, ending) => {
      let ran = false;
      declareMeasure(() => (ran = true));
      const responder: Responder = (msgType) =>
        msgType === "ResolveArgBindings"
          ? { body: { type: "ArgBindingsFailed", outcome, error: "no row at index 0" } }
          : null;

      const result = await driveSupervisor(
        mappedDetails("measure", 0, PARAMS, { should_retry: true }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject(ending);
      expect(ran).toBe(false);
      expect(requestsOf(result, "SetXCom")).toHaveLength(0);
      if (outcome === "skip") {
        expect(
          result.logRecords.some(
            (r) =>
              r["event"] === "[ts-sdk.runtime] Skipping this task instance" &&
              r["reason"] === "Failed to resolve the task's arguments: no row at index 0",
          ),
        ).toBe(true);
      }
    });

    it("skips the instance when a map() function throws SkipError", async () => {
      let ran = false;
      const src = testDag.task("src", async (): Promise<string[]> => ["a", "c"])();
      testDag
        .task("picky", async (_args: { path: string }) => {
          ran = true;
        })
        .expand({
          path: src.map((path) => {
            if (path === "c") throw new SkipError("c is not wanted");
            return path;
          }),
        });
      const responder: Responder = (msgType) =>
        msgType === "ResolveArgBindings"
          ? { body: resolved(literalOf("path", "c", { apply_map: true })) }
          : null;

      const result = await driveSupervisor(
        mappedDetails("picky", 1, [{ name: "path", kind: "param" }], { should_retry: true }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "skipped" });
      expect(ran).toBe(false);
      expect(
        result.logRecords.some(
          (r) =>
            r["event"] === "[ts-sdk.runtime] Skipping this task instance" &&
            r["reason"] === "c is not wanted",
        ),
      ).toBe(true);
    });

    it("skips the instance when its handler throws SkipError, and pushes nothing", async () => {
      declareMeasure(() => {
        throw new SkipError("a.csv is empty");
      });
      const responder: Responder = (msgType) =>
        msgType === "ResolveArgBindings"
          ? {
              body: resolved(
                literalOf("bucket", "raw"),
                literalOf("path", "a", { apply_map: true }),
              ),
            }
          : null;

      const result = await driveSupervisor(
        mappedDetails("measure", 0, PARAMS, { should_retry: true }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "skipped" });
      expect(requestsOf(result, "SetXCom")).toHaveLength(0);
    });

    it("fails the instance without a retry when the sidecar sends a binding it cannot bind", async () => {
      let ran = false;
      declareMeasure(() => (ran = true));
      const responder: Responder = (msgType) =>
        msgType === "ResolveArgBindings"
          ? { body: resolved(literalOf("path", "a", { transform: "upper" })) }
          : null;

      const result = await driveSupervisor(
        mappedDetails("measure", 0, PARAMS, { should_retry: true }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(ran).toBe(false);
    });

    it("asks nothing for a task that is not mapped", async () => {
      testDag.task("plain", async ({ n }: { n: number }) => n)({ n: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("plain", "test_dag", "r1", {
          arg_bindings: [{ name: "n", kind: "literal", value: 3 }],
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "ResolveArgBindings")).toHaveLength(0);
    });

    it("asks nothing for a mapped instance that has no stored bindings", async () => {
      declareMeasure();

      const result = await driveSupervisor(mappedDetails("measure", 0, []));

      expect(requestsOf(result, "ResolveArgBindings")).toHaveLength(0);
    });

    it("asks nothing for a task of a Python Dag, whose bindings arrive resolved", async () => {
      let seen: unknown;
      bundle.register(
        new TaskHandler("py_dag", "transform", async (args: { row: string }) => {
          seen = { ...args };
        }),
      );
      const details = makeStartupDetails("transform", "py_dag", "r1", {
        arg_bindings: [{ name: "row", kind: "literal", value: "uk" }],
      }) as { ti: { map_index: number } };
      details.ti.map_index = 2;

      const result = await driveSupervisor(details);

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen).toEqual({ row: "uk" });
      expect(requestsOf(result, "ResolveArgBindings")).toHaveLength(0);
    });

    it("hands a reduce's lazy sequence to a task that reads every instance", async () => {
      let length: number | undefined;
      const mapped = testDag
        .task("measure", async ({ n }: { n: number }) => n)
        .expand({ n: [1, 2] });
      testDag.task("summarize", async ({ all }: { all: XComSequence<number> }) => {
        length = await all.length();
      })({ all: mapped });
      const responder: Responder = (msgType) =>
        msgType === "GetXComCount" ? { body: { type: "XComCountResponse", len: 2 } } : null;

      const result = await driveSupervisor(
        makeStartupDetails("summarize", "test_dag", "r1", {
          arg_bindings: [{ name: "all", kind: "sequence", task_id: "measure" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(length).toBe(2);
      expect(requestsOf(result, "ResolveArgBindings")).toHaveLength(0);
    });

    describe("of a Python Dag's stub task", () => {
      /** The startup details of one instance of a mapped stub task. */
      function stubDetails(
        taskId: string,
        mapIndex: number,
        bindings: Record<string, unknown>[],
        tiContext: Record<string, unknown> = {},
      ): unknown {
        const details = makeStartupDetails(taskId, "py_dag", "r1", {
          arg_bindings: bindings,
          ...tiContext,
        }) as { ti: { map_index: number } };
        details.ti.map_index = mapIndex;
        return details;
      }

      it.each([
        [0, "uk", "eu:uk"],
        [1, "fr", "eu:fr"],
      ])("hands map index %i the values the supervisor resolved", async (index, row, value) => {
        bundle.register(
          new TaskHandler("py_dag", "transform", async (args: { region: string; row: string }) => {
            await getClient().setRenderedMapIndex(args.row);
            return `${args.region}:${args.row}`;
          }),
        );

        const result = await driveSupervisor(
          stubDetails("transform", index, [literalOf("region", "eu"), literalOf("row", row)], {
            expanded_ti_count: 2,
          }),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(requestsOf(result, "SetRenderedMapIndex")).toEqual([
          { type: "SetRenderedMapIndex", rendered_map_index: row },
        ]);
        expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value });
        expect(requestsOf(result, "ResolveArgBindings")).toHaveLength(0);
      });

      it("hands a reduce every instance of the mapped task, read on demand", async () => {
        let seen: unknown;
        bundle.register(
          new TaskHandler(
            "py_dag",
            "report",
            async ({ totals }: { totals: XComSequence<string> }) => {
              seen = { length: await totals.length(), values: await totals.slice() };
              return await totals.length();
            },
          ),
        );
        const responder: Responder = (msgType) =>
          msgType === "GetXComCount"
            ? { body: { type: "XComCountResponse", len: 2 } }
            : msgType === "GetXComSequenceSlice"
              ? { body: { type: "XComSequenceSliceResult", root: ["eu:uk", "eu:fr"] } }
              : null;

        const result = await driveSupervisor(
          makeStartupDetails("report", "py_dag", "r1", {
            arg_bindings: [{ name: "totals", kind: "sequence", task_id: "transform" }],
          }),
          responder,
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(seen).toEqual({ length: 2, values: ["eu:uk", "eu:fr"] });
        expect(requestsOf(result, "GetXCom")).toEqual([]);
        expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value: 2 });
      });

      it("fails the instance without a retry when a binding reaches it unresolved", async () => {
        let ran = false;
        bundle.register(
          new TaskHandler("py_dag", "transform", async () => {
            ran = true;
          }),
        );

        const result = await driveSupervisor(
          stubDetails("transform", 1, [{ name: "row", kind: "param" }], { should_retry: true }),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
        expect(ran).toBe(false);
        expect(requestsOf(result, "SetXCom")).toHaveLength(0);
        expect(
          result.logRecords.some((r) => JSON.stringify(r).includes("arrived unresolved")),
        ).toBe(true);
      });
    });
  });

  describe("task assets", () => {
    const ORDERS = new Asset({ name: "orders", uri: "file:///data/orders" });
    const CUSTOMERS = new Asset({ name: "customers", uri: "FILE:///data/Customers/" });
    const EXPORTS = new AssetAlias({ name: "daily_exports" });

    const ORDERS_PROFILE = { name: "orders", uri: "file:///data/orders", type: "Asset" };
    const CUSTOMERS_PROFILE = { name: "customers", uri: "file:///data/customers", type: "Asset" };
    const EXPORTS_PROFILE = { name: "daily_exports", type: "AssetAlias" };

    const ORDERS_KEY = { name: "orders", uri: "file:///data/orders" };

    interface AnswerOptions {
      readonly inactive?: unknown[];
      readonly assets?: Record<string, unknown>[];
      /** The events of the asset event queries, oldest first, whatever the filter is. */
      readonly events?: Record<string, unknown>[];
    }

    /** A supervisor that normalizes by lower-casing and knows the assets in `assets`. */
    function answers({ inactive = [], assets = [], events = [] }: AnswerOptions = {}): Responder {
      return (msgType, body) => {
        switch (msgType) {
          case "GetAssetEventByAsset":
          case "GetAssetEventByAssetAlias":
            return { body: { type: "AssetEventsResult", asset_events: events } };
          case "ValidateInletsAndOutlets":
            return { body: { type: "InactiveAssetsResult", inactive_assets: inactive } };
          case "NormalizeAssetUris":
            return {
              body: {
                type: "NormalizedAssetUris",
                uris: Object.fromEntries(
                  (body["uris"] as string[]).map((uri) => [
                    uri,
                    uri.toLowerCase().replace(/\/$/, ""),
                  ]),
                ),
              },
            };
          case "GetAssetByName":
          case "GetAssetByUri": {
            const found = assets.find(
              (a) =>
                a[msgType === "GetAssetByName" ? "name" : "uri"] === (body["name"] ?? body["uri"]),
            );
            return found
              ? { body: { type: "AssetResult", group: "asset", ...found } }
              : { body: null, error: { error: "ASSET_NOT_FOUND", detail: {} } };
          }
          default:
            return null;
        }
      };
    }

    const assetRequests = (result: MockResult) =>
      result.runtimeRequests
        .map((r) => r.type)
        .filter((type) =>
          [
            "ValidateInletsAndOutlets",
            "NormalizeAssetUris",
            "GetAssetByName",
            "GetAssetByUri",
          ].includes(type),
        );

    it("sends the outlets and the events a Dag definition's task recorded", async () => {
      testDag.task(
        async () => {
          const ctx = getContext();
          ctx.outletEvents(ORDERS).setExtra({ rows: 42 });
          ctx.outletEvents(ORDERS).addPartitions(["2026-12-01"]);
          await ctx
            .outletEvents(EXPORTS)
            .add(new Asset({ name: "export_1", uri: "FILE:///data/Exports/1" }), { rows: 7 });
          return "done";
        },
        { taskId: "produce", outlets: [ORDERS, EXPORTS], inlets: [ORDERS] },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("produce", "test_dag", "r1", {
          task_assets: { inlets: [ORDERS_PROFILE], outlets: [ORDERS_PROFILE, EXPORTS_PROFILE] },
        }),
        answers(),
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        task_outlets: [ORDERS_PROFILE, EXPORTS_PROFILE],
        outlet_events: [
          { dest_asset_key: ORDERS_KEY, extra: { rows: 42 }, partition_key: "2026-12-01" },
          {
            source_alias_name: "daily_exports",
            dest_asset_key: { name: "export_1", uri: "file:///data/exports/1" },
            dest_asset_extra: {},
            extra: { rows: 7 },
          },
        ],
      });
      // The check comes before the handler, and the run context needs no normalizing.
      expect(assetRequests(result)).toEqual(["ValidateInletsAndOutlets", "NormalizeAssetUris"]);
      expect(requestsOf(result, "NormalizeAssetUris")).toEqual([
        { type: "NormalizeAssetUris", uris: ["FILE:///data/Exports/1"] },
      ]);
      expect(result.runtimeRequests.map((r) => r.type)).toEqual([
        "ValidateInletsAndOutlets",
        "NormalizeAssetUris",
        "SetXCom",
      ]);
    });

    it("sends the events a stub TaskHandler recorded, with the assets of its run context", async () => {
      bundle.register(
        new TaskHandler("py_dag", "load", async () => {
          getContext().outletEvents(ORDERS).setExtra({ rows: 1 });
        }),
      );

      const result = await driveSupervisor(
        makeStartupDetails("load", "py_dag", "r1", {
          task_assets: { outlets: [ORDERS_PROFILE] },
        }),
        answers(),
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        task_outlets: [ORDERS_PROFILE],
        outlet_events: [{ dest_asset_key: ORDERS_KEY, extra: { rows: 1 } }],
      });
      expect(assetRequests(result)).toEqual(["ValidateInletsAndOutlets"]);
    });

    it("sends the assets of an operator the SDK runs itself", async () => {
      testDag.task(triggerDagRun({ dagId: "downstream", runId: "given" }), {
        taskId: "trigger",
        outlets: [ORDERS],
      })();

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", {
          task_assets: { outlets: [ORDERS_PROFILE] },
        }),
        (msgType, body) =>
          msgType === "TriggerDagRun"
            ? { body: { type: "OKResponse", ok: true } }
            : answers()(msgType, body),
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        task_outlets: [ORDERS_PROFILE],
      });
      expect(assetRequests(result)).toEqual(["ValidateInletsAndOutlets"]);
      expect(result.runtimeRequests[0]!.type).toBe("ValidateInletsAndOutlets");
    });

    it("sends no asset request for a task without assets", async () => {
      testDag.task(async () => "plain", { taskId: "plain" })();

      const result = await driveSupervisor(makeStartupDetails("plain"), answers());

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        task_outlets: [],
        outlet_events: [],
      });
      expect(assetRequests(result)).toEqual([]);
    });

    it("sends no events for a task that fails", async () => {
      testDag.task(
        async () => {
          getContext().outletEvents(ORDERS).setExtra({ rows: 1 });
          throw new Error("boom");
        },
        { taskId: "produce", outlets: [ORDERS] },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("produce", "test_dag", "r1", {
          task_assets: { outlets: [ORDERS_PROFILE] },
        }),
        answers(),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("fails the task without a retry, before its handler, when an asset is inactive", async () => {
      let ran = false;
      testDag.task(
        async () => {
          ran = true;
        },
        { taskId: "produce", outlets: [ORDERS] },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("produce", "test_dag", "r1", {
          should_retry: true,
          task_assets: { outlets: [ORDERS_PROFILE] },
        }),
        answers({ inactive: [ORDERS_PROFILE] }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(ran).toBe(false);
      expect(
        result.logRecords.some((r) =>
          JSON.stringify(r).includes(
            "Task has the following inactive assets in its inlets or outlets: Asset(name='orders', uri='file:///data/orders')",
          ),
        ),
      ).toBe(true);
    });

    it("fails the task, and retries it, when an inlet reference points at no asset", async () => {
      let ran = false;
      testDag.task(
        async () => {
          ran = true;
        },
        { taskId: "plan", inlets: [Asset.ref({ name: "gone" })] },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("plan", "test_dag", "r1", {
          should_retry: true,
          task_assets: { inlets: [{ name: "gone", type: "AssetNameRef" }] },
        }),
        answers(),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "RetryTask" });
      expect(ran).toBe(false);
      expect(assetRequests(result)).toEqual(["GetAssetByName"]);
    });

    it("looks up the asset of an inlet reference before the handler runs", async () => {
      const order: string[] = [];
      testDag.task(
        async () => {
          order.push("handler");
        },
        { taskId: "plan", inlets: [Asset.ref({ name: "orders" })] },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("plan", "test_dag", "r1", {
          task_assets: { inlets: [{ name: "orders", type: "AssetNameRef" }] },
        }),
        (msgType, body) => {
          order.push(msgType);
          return answers({ assets: [ORDERS_KEY] })(msgType, body);
        },
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(order).toEqual([
        "TaskStarted",
        "GetAssetByName",
        "ValidateInletsAndOutlets",
        "handler",
      ]);
    });

    it("fails the task when its handler asks for an asset that is not an outlet", async () => {
      testDag.task(
        async () => {
          getContext().outletEvents(CUSTOMERS);
        },
        { taskId: "produce", outlets: [ORDERS] },
      )();

      const result = await driveSupervisor(
        makeStartupDetails("produce", "test_dag", "r1", {
          task_assets: { outlets: [ORDERS_PROFILE] },
        }),
        answers(),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.some((r) =>
          JSON.stringify(r).includes('The asset \\"customers\\" is not an outlet of this task'),
        ),
      ).toBe(true);
    });

    it("normalizes the declared assets first when the run context has no task_assets", async () => {
      testDag.task(
        async () => {
          getContext().outletEvents(CUSTOMERS).setExtra({ rows: 3 });
        },
        { taskId: "produce", outlets: [CUSTOMERS, EXPORTS] },
      )();

      const result = await driveSupervisor(makeStartupDetails("produce"), answers());

      expect(requestsOf(result, "NormalizeAssetUris")).toEqual([
        { type: "NormalizeAssetUris", uris: ["FILE:///data/Customers/"] },
      ]);
      expect(assetRequests(result)).toEqual(["NormalizeAssetUris", "ValidateInletsAndOutlets"]);
      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        task_outlets: [CUSTOMERS_PROFILE, EXPORTS_PROFILE],
        outlet_events: [
          {
            dest_asset_key: { name: "customers", uri: "file:///data/customers" },
            extra: { rows: 3 },
          },
        ],
      });
    });

    it("fails the task when the supervisor rejects a declared URI", async () => {
      testDag.task(async () => "never", { taskId: "produce", outlets: [CUSTOMERS] })();

      const result = await driveSupervisor(
        makeStartupDetails("produce", "test_dag", "r1", { should_retry: true }),
        (msgType) =>
          msgType === "NormalizeAssetUris"
            ? {
                body: null,
                error: {
                  error: "GENERIC_ERROR",
                  detail: { message: "Invalid asset URI at position 0" },
                },
              }
            : null,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "RetryTask" });
      expect(
        result.logRecords.some((r) =>
          JSON.stringify(r).includes("Invalid asset URI at position 0"),
        ),
      ).toBe(true);
    });

    it("gives a stub TaskHandler without task_assets no assets", async () => {
      bundle.register(
        new TaskHandler("py_dag", "load", async () => {
          getContext().outletEvents(ORDERS);
        }),
      );

      const result = await driveSupervisor(makeStartupDetails("load", "py_dag"), answers());

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(assetRequests(result)).toEqual([]);
    });

    describe("inlet events and triggering events", () => {
      const wireEvent = (id: number, extra: object, partition: string | null = null) => ({
        id,
        timestamp: "2026-12-01T08:30:00Z",
        extra,
        asset: { ...ORDERS_KEY, group: "asset", extra: {} },
        created_dagruns: [],
        source_task_id: "produce",
        source_dag_id: "producer",
        source_run_id: "r1",
        source_map_index: -1,
        partition_key: partition,
      });

      const consumedEvent = (extra: object, aliases: string[] = []) => ({
        asset: { ...ORDERS_KEY, extra: {} },
        extra,
        source_task_id: "produce",
        source_dag_id: "producer",
        source_run_id: "r1",
        source_map_index: -1,
        source_aliases: aliases.map((name) => ({ name })),
        timestamp: "2026-12-01T08:30:00Z",
        partition_key: null,
      });

      const sentOf = (result: MockResult) =>
        requestsOf(result, "SetXCom").map((body) => body["value"]);

      it("reads the events of an inlet and the events that triggered the run", async () => {
        testDag.task(
          async () => {
            const why = getContext().triggeringAssetEvents(ORDERS);
            const events = getClient().inletEvents(ORDERS);
            const recent = await events.query({ ascending: false, limit: 5 });
            const oldest = await events.first({ partitionKey: "2026-12-01" });
            const newest = await events.last({ extra: { rows: "42" } });
            return {
              triggering: why.map((event) => event.extra),
              recent: recent.length,
              oldest: oldest?.partitionKey ?? null,
              newest: newest?.id ?? null,
            };
          },
          { taskId: "consume", inlets: [ORDERS] },
        )();

        const result = await driveSupervisor(
          makeStartupDetails("consume", "test_dag", "r1", {
            task_assets: { inlets: [ORDERS_PROFILE] },
            dag_run: { consumed_asset_events: [consumedEvent({ rows: 42 })] },
          }),
          answers({
            events: [wireEvent(1, { rows: 42 }, "2026-12-01"), wireEvent(2, { rows: 7 })],
          }),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(sentOf(result)).toEqual([
          { triggering: [{ rows: 42 }], recent: 2, oldest: "2026-12-01", newest: 1 },
        ]);
        expect(requestsOf(result, "GetAssetEventByAsset")).toEqual([
          { type: "GetAssetEventByAsset", ...ORDERS_KEY, ascending: false, limit: 5 },
          {
            type: "GetAssetEventByAsset",
            ...ORDERS_KEY,
            ascending: true,
            limit: 1,
            partition_key: "2026-12-01",
          },
          {
            type: "GetAssetEventByAsset",
            ...ORDERS_KEY,
            ascending: false,
            limit: 1,
            extra: { rows: "42" },
          },
        ]);
      });

      it("reads an inlet declared as a reference by the asset it points at", async () => {
        testDag.task(
          async () => (await getClient().inletEvents(ORDERS).query()).map((event) => event.id),
          { taskId: "consume", inlets: [Asset.ref({ name: "orders" })] },
        )();

        const result = await driveSupervisor(
          makeStartupDetails("consume", "test_dag", "r1", {
            task_assets: { inlets: [{ name: "orders", type: "AssetNameRef" }] },
          }),
          answers({ assets: [ORDERS_KEY], events: [wireEvent(3, {})] }),
        );

        expect(sentOf(result)).toEqual([[3]]);
        expect(requestsOf(result, "GetAssetEventByAsset")).toEqual([
          { type: "GetAssetEventByAsset", ...ORDERS_KEY, ascending: true },
        ]);
      });

      it("gives a stub TaskHandler the events of the assets of its run context", async () => {
        bundle.register(
          new TaskHandler("py_dag", "consume_stub", async () => ({
            triggering: getContext()
              .triggeringAssetEvents(Asset.ref({ name: "orders" }))
              .map((event) => event.extra),
            recent: (
              await getClient()
                .inletEvents(Asset.ref({ name: "orders" }))
                .query()
            ).length,
          })),
        );

        const result = await driveSupervisor(
          makeStartupDetails("consume_stub", "py_dag", "r1", {
            task_assets: { inlets: [ORDERS_PROFILE] },
            dag_run: { consumed_asset_events: [consumedEvent({ via: "stub" })] },
          }),
          answers({ events: [wireEvent(5, { via: "stub" })] }),
        );

        expect(sentOf(result)).toEqual([{ triggering: [{ via: "stub" }], recent: 1 }]);
      });

      it("gives a stub TaskHandler without task_assets no inlets, and still its triggering events", async () => {
        bundle.register(
          new TaskHandler("py_dag", "consume_stub", async () => {
            const triggering = getContext().triggeringAssetEvents(ORDERS).length;
            getClient().inletEvents(ORDERS);
            return triggering;
          }),
        );

        const result = await driveSupervisor(
          makeStartupDetails("consume_stub", "py_dag", "r1", {
            dag_run: { consumed_asset_events: [consumedEvent({})] },
          }),
          answers(),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
        expect(
          result.logRecords.some((r) => JSON.stringify(r).includes("is not an inlet of this task")),
        ).toBe(true);
      });
    });

    describe("asset state store", () => {
      /** A supervisor that keeps asset state in memory, addressing an asset as `name:x` or `uri:y`. */
      function storing(): Responder {
        const values = new Map<string, unknown>();
        const scope = (body: Record<string, unknown>) =>
          body["name"] !== undefined ? `name:${body["name"]}` : `uri:${body["uri"]}`;
        return (msgType, body) => {
          const verb = /^(Get|Set|Delete|Clear)AssetStateStoreBy(Name|Uri)$/.exec(msgType)?.[1];
          switch (verb) {
            case "Get": {
              const key = `${scope(body)}/${body["key"]}`;
              return values.has(key)
                ? { body: { type: "AssetStateStoreResult", value: values.get(key) } }
                : { body: { type: "ErrorResponse", error: "ASSET_STORE_NOT_FOUND" } };
            }
            case "Set":
              values.set(`${scope(body)}/${body["key"]}`, body["value"]);
              return { body: { type: "OKResponse", ok: true } };
            case "Delete":
              values.delete(`${scope(body)}/${body["key"]}`);
              return { body: { type: "OKResponse", ok: true } };
            case "Clear":
              for (const key of [...values.keys()]) {
                if (key.startsWith(`${scope(body)}/`)) values.delete(key);
              }
              return { body: { type: "OKResponse", ok: true } };
            default:
              return answers()(msgType, body);
          }
        };
      }

      it("keeps a value per asset through set, get, delete and clear", async () => {
        testDag.task(
          async () => {
            const store = getClient().assetStateStore(ORDERS);
            await store.set("watermark", "w1");
            const got = await store.get<string>("watermark");
            await store.delete("watermark");
            const gone = await store.get("watermark");
            await store.set("a", { x: 1 });
            await store.clear();
            return { got, gone, cleared: await store.get("a") };
          },
          { taskId: "stateful", outlets: [ORDERS] },
        )();

        const result = await driveSupervisor(
          makeStartupDetails("stateful", "test_dag", "r1", {
            task_assets: { outlets: [ORDERS_PROFILE] },
          }),
          storing(),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(requestsOf(result, "SetXCom").map((body) => body["value"])).toEqual([
          { got: "w1", gone: null, cleared: null },
        ]);
        expect(
          result.runtimeRequests
            .filter((request) => /AssetStateStore/.test(request.type))
            .map(({ type, body }) => [type, body["name"], body["key"]]),
        ).toEqual([
          ["SetAssetStateStoreByName", "orders", "watermark"],
          ["GetAssetStateStoreByName", "orders", "watermark"],
          ["DeleteAssetStateStoreByName", "orders", "watermark"],
          ["GetAssetStateStoreByName", "orders", "watermark"],
          ["SetAssetStateStoreByName", "orders", "a"],
          ["ClearAssetStateStoreByName", "orders", undefined],
          ["GetAssetStateStoreByName", "orders", "a"],
        ]);
      });

      it("addresses a reference by URI, and a stub TaskHandler, with the assets of its run context", async () => {
        bundle.register(
          new TaskHandler("py_dag", "stateful_stub", async () => {
            const store = getClient().assetStateStore(Asset.ref({ uri: "file:///data/raw" }));
            await store.set("k", 1);
            return store.get("k");
          }),
        );

        const supervisor = storing();
        const result = await driveSupervisor(
          makeStartupDetails("stateful_stub", "py_dag", "r1", {
            task_assets: { inlets: [{ uri: "file:///data/raw", type: "AssetUriRef" }] },
          }),
          (msgType, body) =>
            msgType === "GetAssetByUri"
              ? {
                  body: {
                    type: "AssetResult",
                    name: "raw",
                    uri: "file:///data/raw",
                    group: "asset",
                  },
                }
              : supervisor(msgType, body),
        );

        expect(requestsOf(result, "SetAssetStateStoreByUri")).toEqual([
          { type: "SetAssetStateStoreByUri", uri: "file:///data/raw", key: "k", value: 1 },
        ]);
        expect(requestsOf(result, "SetXCom").map((body) => body["value"])).toEqual([1]);
      });

      it("fails the task when its handler asks for the state of an asset it does not declare", async () => {
        testDag.task(
          async () => {
            getClient().assetStateStore(CUSTOMERS);
          },
          { taskId: "stateful", inlets: [ORDERS] },
        )();

        const result = await driveSupervisor(
          makeStartupDetails("stateful", "test_dag", "r1", {
            task_assets: { inlets: [ORDERS_PROFILE] },
          }),
          storing(),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
        expect(
          result.logRecords.some((r) =>
            JSON.stringify(r).includes(
              'The asset \\"customers\\" is neither an inlet nor an outlet of this task',
            ),
          ),
        ).toBe(true);
      });
    });

    it("sends the outlets for each instance of a mapped task", async () => {
      bundle.register(
        new TaskHandler("py_dag", "fan", async ({ n }: { n: number }) => {
          getContext().outletEvents(ORDERS).setExtra({ n });
        }),
      );
      const details = makeStartupDetails("fan", "py_dag", "r1", {
        arg_bindings: [{ name: "n", kind: "literal", value: 2 }],
        task_assets: { outlets: [ORDERS_PROFILE] },
      }) as { ti: { map_index: number } };
      details.ti.map_index = 1;

      const result = await driveSupervisor(details, answers());

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        task_outlets: [ORDERS_PROFILE],
        outlet_events: [{ dest_asset_key: ORDERS_KEY, extra: { n: 2 } }],
      });
    });

    describe("a stub TaskHandler's outlets", () => {
      const messageOf = (result: MockResult, text: string) =>
        result.logRecords.some((r) => JSON.stringify(r).includes(text));

      it("records the event of an outlet it names by reference, under the asset of the run context", async () => {
        bundle.register(
          new TaskHandler("py_dag", "by_name", async () => {
            getContext()
              .outletEvents(Asset.ref({ name: "orders" }))
              .setExtra({ via: "stub" });
          }),
          new TaskHandler("py_dag", "by_uri", async () => {
            getContext()
              .outletEvents(Asset.ref({ uri: ORDERS_KEY.uri }))
              .setExtra({ via: "uri" });
          }),
        );

        for (const [taskId, extra] of [
          ["by_name", { via: "stub" }],
          ["by_uri", { via: "uri" }],
        ] as const) {
          const result = await driveSupervisor(
            makeStartupDetails(taskId, "py_dag", "r1", {
              task_assets: { outlets: [ORDERS_PROFILE] },
            }),
            answers(),
          );

          expect(result.firstResponse!.body).toMatchObject({
            type: "SucceedTask",
            task_outlets: [ORDERS_PROFILE],
            outlet_events: [{ dest_asset_key: ORDERS_KEY, extra }],
          });
          // The run context holds the asset, so a reference to it needs no lookup.
          expect(assetRequests(result)).toEqual(["ValidateInletsAndOutlets"]);
        }
      });

      it("looks up an outlet the Python task declared as a reference, before the handler runs", async () => {
        bundle.register(
          new TaskHandler("py_dag", "by_ref", async () => {
            getContext().outletEvents(ORDERS).setExtra({ via: "ref" });
          }),
        );

        const result = await driveSupervisor(
          makeStartupDetails("by_ref", "py_dag", "r1", {
            task_assets: { outlets: [{ name: "orders", type: "AssetNameRef" }] },
          }),
          answers({ assets: [ORDERS_KEY] }),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "SucceedTask",
          task_outlets: [{ name: "orders", type: "AssetNameRef" }],
          outlet_events: [{ dest_asset_key: ORDERS_KEY, extra: { via: "ref" } }],
        });
        expect(assetRequests(result)).toEqual(["GetAssetByName", "ValidateInletsAndOutlets"]);
      });

      it("reports the outlets of a stub that records no event, so Airflow adds the default one", async () => {
        bundle.register(new TaskHandler("py_dag", "quiet", async () => "quiet"));

        const result = await driveSupervisor(
          makeStartupDetails("quiet", "py_dag", "r1", {
            task_assets: { outlets: [ORDERS_PROFILE, EXPORTS_PROFILE] },
          }),
          answers(),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "SucceedTask",
          task_outlets: [ORDERS_PROFILE, EXPORTS_PROFILE],
          outlet_events: [],
        });
      });

      it("adds an event through an alias the Python task declares", async () => {
        bundle.register(
          new TaskHandler("py_dag", "export", async () => {
            await getContext()
              .outletEvents(EXPORTS)
              .add(new Asset({ name: "export_1", uri: "FILE:///data/Exports/1" }), { rows: 7 });
          }),
        );

        const result = await driveSupervisor(
          makeStartupDetails("export", "py_dag", "r1", {
            task_assets: { outlets: [EXPORTS_PROFILE] },
          }),
          answers(),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "SucceedTask",
          task_outlets: [EXPORTS_PROFILE],
          outlet_events: [
            {
              source_alias_name: "daily_exports",
              dest_asset_key: { name: "export_1", uri: "file:///data/exports/1" },
              extra: { rows: 7 },
            },
          ],
        });
      });

      it("fails when the handler names an asset the Python task does not declare", async () => {
        bundle.register(
          new TaskHandler("py_dag", "stray", async () => {
            getContext().outletEvents(CUSTOMERS);
          }),
        );

        const result = await driveSupervisor(
          makeStartupDetails("stray", "py_dag", "r1", {
            task_assets: { outlets: [ORDERS_PROFILE] },
          }),
          answers(),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
        expect(messageOf(result, 'The asset \\"customers\\" is not an outlet of this task')).toBe(
          true,
        );
      });

      it("does not take an inlet for an outlet", async () => {
        bundle.register(
          new TaskHandler("py_dag", "read_only", async () => {
            getContext().outletEvents(Asset.ref({ name: "orders" }));
          }),
        );

        const result = await driveSupervisor(
          makeStartupDetails("read_only", "py_dag", "r1", {
            task_assets: { inlets: [ORDERS_PROFILE] },
          }),
          answers(),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
        expect(
          messageOf(
            result,
            'The reference to the asset named \\"orders\\" is not an outlet of this task',
          ),
        ).toBe(true);
      });

      it("sends a mapped stub's outlets for each instance, whatever name the handler uses", async () => {
        bundle.register(
          new TaskHandler("py_dag", "fan", async ({ n }: { n: number }) => {
            getContext()
              .outletEvents(Asset.ref({ name: "orders" }))
              .setExtra({ n });
          }),
        );

        for (const n of [1, 2, 3]) {
          const details = makeStartupDetails("fan", "py_dag", "r1", {
            arg_bindings: [{ name: "n", kind: "literal", value: n }],
            task_assets: { outlets: [ORDERS_PROFILE] },
          }) as { ti: { map_index: number } };
          details.ti.map_index = n - 1;

          const result = await driveSupervisor(details, answers());

          expect(result.firstResponse!.body).toMatchObject({
            type: "SucceedTask",
            task_outlets: [ORDERS_PROFILE],
            outlet_events: [{ dest_asset_key: ORDERS_KEY, extra: { n } }],
          });
        }
      });
    });
  });

  describe("retry policies", () => {
    class RateLimitError extends Error {}
    class AuthError extends Error {}
    class BusyError extends Error {}

    const dagPolicy = RetryPolicy.chain(
      RetryPolicy.rules(
        RetryRule.on(AuthError, RetryDecision.fail("bad credentials")),
        RetryRule.on(RateLimitError, RetryDecision.retry({ delay: 4, reason: "rate limited" })),
      ),
    );

    /** A Dag whose tasks use `retryPolicy` unless they set their own. */
    function declareDag(retryPolicy: RetryPolicy = dagPolicy): void {
      testDag = new Dag("test_dag", { retryPolicy });
      bundle = new Bundle(testDag, otherDag);
    }

    const retryable = { should_retry: true, max_tries: 3 };

    it("retries with the delay and the reason of the Dag's policy", async () => {
      declareDag();
      testDag.task("call", async () => {
        throw new RateLimitError("429 slow down");
      })();

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expect(result.firstResponse!.body).toMatchObject({
        type: "RetryTask",
        retry_delay_seconds: 4,
        retry_reason: "RetryRules: rate limited",
      });
      expect(result.logRecords).toContainEqual(
        expect.objectContaining({
          event: "[ts-sdk.runtime] Retry policy decision",
          action: "retry",
          reason: "RetryRules: rate limited",
        }),
      );
    });

    it("fails at once, with the reason, though the task has retries left", async () => {
      declareDag();
      testDag.task("call", async () => {
        throw new AuthError("bad key");
      })();

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expect(result.firstResponse!.body).toMatchObject({
        type: "TaskState",
        state: "failed",
        retry_reason: "RetryRules: bad credentials",
      });
    });

    it("uses what the task sets in place of the Dag's policy", async () => {
      declareDag();
      testDag.task(
        "call",
        async () => {
          throw new RateLimitError("429");
        },
        { retryPolicy: RetryPolicy.rules(RetryRule.otherwise(RetryDecision.fail("own rule"))) },
      )();

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expect(result.firstResponse!.body).toMatchObject({
        type: "TaskState",
        state: "failed",
        retry_reason: "own rule",
      });
    });

    it("applies only the task's retries to a task that opted out with none", async () => {
      declareDag();
      testDag.task(
        "call",
        async () => {
          throw new AuthError("bad key");
        },
        { retryPolicy: RetryPolicy.none() },
      )();

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expectRetryWithoutReason(result, "bad key");
      expect(
        result.logRecords.some((r) => String(r["event"]).includes("Retry policy decision")),
      ).toBe(false);
    });

    it("fails a FailTaskError without asking the policy", async () => {
      const policy = vi.fn(() => RetryDecision.retry({ reason: "must not run" }));
      declareDag(policy);
      testDag.task("call", async () => {
        throw new FailTaskError("REGION is not set");
      })();

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(result.firstResponse!.body).not.toHaveProperty("retry_reason");
      expect(policy).not.toHaveBeenCalled();
    });

    it("falls back to the task's retries when the policy throws", async () => {
      declareDag(() => {
        throw new Error("bug in the policy");
      });
      testDag.task("call", async () => {
        throw new Error("boom");
      })();

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expectRetryWithoutReason(result, "boom");
    });

    it("consults the policy for a task whose arguments cannot be bound", async () => {
      const seen: unknown[] = [];
      declareDag((error) => {
        seen.push(error);
        return RetryDecision.retry({ reason: "upstream was empty" });
      });
      testDag.task("call", async () => "should not run")();

      const result = await driveSupervisor(
        makeStartupDetails("call", "test_dag", "r1", {
          ...retryable,
          arg_bindings: [{ name: "totals", kind: "xcom", task_id: "make_totals" }],
        }),
        (msgType) =>
          msgType === "GetXCom"
            ? { body: { type: "ErrorResponse", error: "XCOM_NOT_FOUND" } }
            : null,
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "RetryTask",
        retry_reason: "upstream was empty",
      });
      expect(String(seen[0])).toContain("pushed no return_value XCom");
    });

    it("consults the policy for a failure an operator reports as a message", async () => {
      const seen: unknown[] = [];
      declareDag((error) => {
        seen.push(error);
        return RetryDecision.fail("operator failed");
      });
      testDag.task(triggerDagRun({ dagId: "downstream", failWhenDagIsPaused: true }), {
        taskId: "trigger",
      })();

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", retryable),
        (msgType) =>
          msgType === "GetDag"
            ? { body: { type: "DagResult", dag_id: "downstream", is_paused: true } }
            : null,
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "TaskState",
        state: "failed",
        retry_reason: "operator failed",
      });
      expect(seen[0]).toBeInstanceOf(Error);
      expect((seen[0] as Error).message).toBe("Dag downstream is paused");
    });

    describe("of a loop's gate", () => {
      const loop = {
        node_id: "g",
        index: 1,
        max_iterations: 3,
        terminal_task_id: "g.leaf",
        terminal_is_mapped: false,
        region_id: "0192f0c0-0000-7000-8000-000000000001",
        trajectory: 0,
      };

      it("is asked when the until handler throws, as for any task", async () => {
        declareDag(RetryPolicy.rules(RetryRule.otherwise(RetryDecision.fail("gate policy"))));
        const group = testDag.taskGroup("g");
        group.task("leaf", async () => 1)();
        group.loop(
          async () => {
            throw new Error("cannot decide");
          },
          {},
          { maxIterations: 3 },
        );

        const result = await driveSupervisor(
          makeStartupDetails("g.__loop_gate", "test_dag", "r1", { ...retryable, loop }),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "TaskState",
          retry_reason: "gate policy",
        });
      });

      it("is not asked for a failure that a retry cannot fix", async () => {
        const policy = vi.fn(() => RetryDecision.retry({ reason: "must not run" }));
        declareDag(policy);
        const group = testDag.taskGroup("g");
        group.task("leaf", async () => 1)();
        group.loop(async () => 1 as never, {}, { maxIterations: 3 });

        const result = await driveSupervisor(
          makeStartupDetails("g.__loop_gate", "test_dag", "r1", { ...retryable, loop }),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
        expect(result.firstResponse!.body).not.toHaveProperty("retry_reason");
        expect(policy).not.toHaveBeenCalled();
      });
    });

    describe("that reschedules", () => {
      const busy = RetryPolicy.rules(
        RetryRule.on(
          BusyError,
          RetryDecision.reschedule({ delay: 3, maxReschedules: 2, reason: "still busy" }),
        ),
      );

      function declareBusyTask(): void {
        testDag.task(
          "busy",
          async () => {
            throw new BusyError("no capacity");
          },
          { retries: 1, retryPolicy: busy },
        )();
      }

      it("asks Airflow to run the task again after the delay, without using a retry", async () => {
        declareBusyTask();
        const before = Date.now();

        const result = await driveSupervisor(
          makeStartupDetails("busy", "test_dag", "r1", { ...retryable, task_reschedule_count: 1 }),
        );

        const body = result.firstResponse!.body as Record<string, string>;
        expect(body).toMatchObject({ type: "RescheduleTask", state: "up_for_reschedule" });
        expect(body).not.toHaveProperty("retry_reason");
        expect(Date.parse(body["reschedule_date"]!) - before).toBeGreaterThanOrEqual(3000);
        expect(Date.parse(body["reschedule_date"]!) - before).toBeLessThan(10_000);
        expect(requestsOf(result, "SetXCom")).toEqual([]);
        expect(result.exitCodes).toEqual([]);
      });

      it("falls back to the retry logic, with the bound as the reason, once it is reached", async () => {
        declareBusyTask();

        const result = await driveSupervisor(
          makeStartupDetails("busy", "test_dag", "r1", { ...retryable, task_reschedule_count: 2 }),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "RetryTask",
          retry_reason: "Reschedule limit reached (max_reschedules=2): still busy",
        });
      });

      it("asks the supervisor when the first reschedule started, for a timeout", async () => {
        testDag.task(
          "busy",
          async () => {
            throw new BusyError("no capacity");
          },
          {
            retries: 1,
            retryPolicy: RetryPolicy.rules(
              RetryRule.on(BusyError, RetryDecision.reschedule({ rescheduleTimeout: 3600 })),
            ),
          },
        )();

        const result = await driveSupervisor(
          makeStartupDetails("busy", "test_dag", "r1", {
            should_retry: false,
            max_tries: 1,
            task_reschedule_count: 4,
          }),
          (msgType) =>
            msgType === "GetTaskRescheduleStartDate"
              ? {
                  body: {
                    type: "TaskRescheduleStartDate",
                    start_date: new Date(Date.now() - 2 * 3600_000).toISOString(),
                  },
                }
              : null,
        );

        expect(requestsOf(result, "GetTaskRescheduleStartDate")).toEqual([
          { type: "GetTaskRescheduleStartDate", ti_id: "ti-1", try_number: 1 },
        ]);
        expect(result.firstResponse!.body).toMatchObject({
          type: "TaskState",
          state: "failed",
          retry_reason:
            "Reschedule limit reached (reschedule_timeout=1:00:00): Matched rule for BusyError",
        });
      });

      it("keeps the retry logic, with no reason, when that request fails", async () => {
        testDag.task(
          "busy",
          async () => {
            throw new BusyError("no capacity");
          },
          {
            retryPolicy: RetryPolicy.rules(
              RetryRule.on(BusyError, RetryDecision.reschedule({ rescheduleTimeout: 3600 })),
            ),
          },
        )();

        const result = await driveSupervisor(
          makeStartupDetails("busy", "test_dag", "r1", { ...retryable, task_reschedule_count: 1 }),
          (msgType) =>
            msgType === "GetTaskRescheduleStartDate"
              ? { body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } }
              : null,
        );

        expectRetryWithoutReason(result, "no capacity");
      });
    });

    it("still evaluates the policy after the task timed out", async () => {
      const seen: unknown[] = [];
      declareDag((error) => {
        seen.push(error);
        return RetryDecision.retry({ delay: 1, reason: "timed out" });
      });
      testDag.task("slow", () => {
        return new Promise<never>((_, reject) => {
          const { signal } = getContext();
          signal.addEventListener("abort", () => reject(signal.reason as Error));
        });
      })();

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", { ...retryable, execution_timeout: 0.05 }),
      );

      expect(seen[0]).toBeInstanceOf(TaskTimeoutError);
      expect(result.firstResponse!.body).toMatchObject({
        type: "RetryTask",
        retry_delay_seconds: 1,
        retry_reason: "timed out",
      });
      expect(result.exitCodes).toEqual([0]);
    });

    describe("that Python evaluates", () => {
      class UpstreamError extends Error {}

      const status = retryPolicyRef("retry_policy_plugins.policies.StatusPolicy", {
        fail_when_flag: "off",
      });
      const chained = RetryPolicy.chain(
        RetryPolicy.rules(RetryRule.on(AuthError, RetryDecision.fail("bad credentials"))),
        status,
      );

      function declareUpstreamTask(thrown: unknown = new UpstreamError("503 upstream")): void {
        testDag.task("call", async () => {
          throw thrown;
        })();
      }

      const answering =
        (reply: { body: unknown; error?: unknown }): Responder =>
        (msgType) =>
          msgType === "EvaluateRetryPolicy" ? reply : null;

      it("sends the error and the reference, and ends the task with the decision", async () => {
        declareDag(chained);
        declareUpstreamTask();

        const result = await driveSupervisor(
          makeStartupDetails("call", "test_dag", "r1", retryable),
          answering({
            body: {
              type: "RetryDecisionResult",
              action: "retry",
              retry_delay_seconds: 2,
              reason: "typescript:UpstreamError try 1/3 flag=on",
            },
          }),
        );

        expect(requestsOf(result, "EvaluateRetryPolicy")).toEqual([
          {
            type: "EvaluateRetryPolicy",
            error: {
              language: "typescript",
              error_types: ["UpstreamError", "Error"],
              message: "503 upstream",
              stack: expect.stringContaining("503 upstream\n    at "),
            },
            ref: {
              path: "retry_policy_plugins.policies.StatusPolicy",
              kwargs: { fail_when_flag: "off" },
            },
          },
        ]);
        expect(result.firstResponse!.body).toMatchObject({
          type: "RetryTask",
          retry_delay_seconds: 2,
          retry_reason:
            "StatusPolicy: typescript:UpstreamError try 1/3 flag=on (after RetryRules: no decision)",
        });
      });

      it("sends the type of a thrown string", async () => {
        declareDag(status);
        declareUpstreamTask("boom");

        const result = await driveSupervisor(
          makeStartupDetails("call", "test_dag", "r1", retryable),
          answering({ body: { type: "RetryDecisionResult", action: "default" } }),
        );

        expect(requestsOf(result, "EvaluateRetryPolicy")[0]).toMatchObject({
          error: { error_types: ["string"], message: "boom", stack: null },
        });
        expectRetryWithoutReason(result, "boom");
      });

      it("fails the task with its reason when Python says fail", async () => {
        declareDag(status);
        declareUpstreamTask();

        const result = await driveSupervisor(
          makeStartupDetails("call", "test_dag", "r1", retryable),
          answering({
            body: { type: "RetryDecisionResult", action: "fail", reason: "flag off" },
          }),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "TaskState",
          state: "failed",
          retry_reason: "flag off",
        });
      });

      it("reschedules the task when Python says reschedule", async () => {
        declareDag(status);
        declareUpstreamTask();

        const result = await driveSupervisor(
          makeStartupDetails("call", "test_dag", "r1", retryable),
          answering({
            body: {
              type: "RetryDecisionResult",
              action: "reschedule",
              retry_delay_seconds: 5,
              max_reschedules: 2,
            },
          }),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "RescheduleTask",
          state: "up_for_reschedule",
        });
      });

      it("is not asked when a rule before it decides", async () => {
        declareDag(chained);
        declareUpstreamTask(new AuthError("bad key"));

        const result = await driveSupervisor(
          makeStartupDetails("call", "test_dag", "r1", retryable),
        );

        expect(requestsOf(result, "EvaluateRetryPolicy")).toEqual([]);
        expect(result.firstResponse!.body).toMatchObject({
          type: "TaskState",
          retry_reason: "RetryRules: bad credentials",
        });
      });

      it("is not asked for a FailTaskError", async () => {
        declareDag(status);
        declareUpstreamTask(new FailTaskError("REGION is not set"));

        const result = await driveSupervisor(
          makeStartupDetails("call", "test_dag", "r1", retryable),
        );

        expect(requestsOf(result, "EvaluateRetryPolicy")).toEqual([]);
        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      });

      it("takes the task's retries when Airflow answers with an error", async () => {
        declareDag(status);
        declareUpstreamTask();

        const result = await driveSupervisor(
          makeStartupDetails("call", "test_dag", "r1", retryable),
          answering({
            body: {
              type: "ErrorResponse",
              error: "GENERIC_ERROR",
              detail: { message: "retry policy raised" },
            },
          }),
        );

        expectRetryWithoutReason(result, "503 upstream");
        expect(result.logRecords).toContainEqual(
          expect.objectContaining({
            event: "[ts-sdk.runtime] Python retry policy request failed",
            policy: "StatusPolicy",
            error: "retry policy raised",
          }),
        );
      });

      it("takes the task's retries when what Airflow answers is not a decision", async () => {
        declareDag(status);
        declareUpstreamTask();

        const result = await driveSupervisor(
          makeStartupDetails("call", "test_dag", "r1", retryable),
          answering({ body: { type: "RetryDecisionResult", action: "reschedule" } }),
        );

        expectRetryWithoutReason(result, "503 upstream");
      });
    });

    it("leaves a stub TaskHandler to the task's retries, since it can have no policy", async () => {
      declareDag();
      bundle.register(
        new TaskHandler("py_dag", "work", async () => {
          throw new RateLimitError("429");
        }),
      );

      const result = await driveSupervisor(makeStartupDetails("work", "py_dag", "r1", retryable));

      expectRetryWithoutReason(result, "429");
    });
  });
});
