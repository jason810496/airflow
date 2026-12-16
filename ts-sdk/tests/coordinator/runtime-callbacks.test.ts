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

// Drives the runtime with the callback requests Airflow starts it with, through an in-process
// supervisor over the same frame codec the integration test uses. A callback run sends no response:
// its exit code is the outcome, which the tests read from the `exitProcess` stub.

import { createServer, type Server, type Socket } from "node:net";
import { decode, encode } from "@msgpack/msgpack";
import { describe, expect, it } from "vitest";

import { startCoordinator } from "../../src/coordinator/runtime.js";
import { Bundle } from "../../src/sdk/bundle.js";
import { CallbackClientError } from "../../src/sdk/client.js";
import type { CallbackContext } from "../../src/sdk/callbacks.js";
import { Dag } from "../../src/sdk/dag.js";
import * as deadlines from "../../src/sdk/deadlines.js";
import { getClient } from "../../src/sdk/task.js";

const WIRE_RUN = {
  dag_id: "reports",
  run_id: "manual__1",
  run_after: "2026-12-16T10:00:00Z",
  run_type: "manual",
};

const BASE = {
  dag_rel_path: "reports.mjs",
  bundle_info: { name: "dags", version: null },
  start_date: "2026-12-16T10:00:00Z",
  sentry_integration: "",
  dag_id: "reports",
  run_id: "manual__1",
};

const DAG_FAILED = {
  ...BASE,
  type: "DagCallbackStartupDetails",
  dag_run: WIRE_RUN,
  state: "failed",
  reason: "task_failure",
};

const TASK_RETRY = {
  ...BASE,
  type: "TaskCallbackStartupDetails",
  ti: { id: "ti-1", task_id: "load", dag_id: "reports", run_id: "manual__1", try_number: 1 },
  ti_context: null,
  state: "up_for_retry",
  error: "heartbeat timeout",
};

const DEADLINE = {
  ...BASE,
  type: "DeadlineCallbackStartupDetails",
  dag_run: WIRE_RUN,
  path: "escalate",
  deadline: { id: "dl-1", deadline_time: "2026-12-16T11:00:00Z" },
};

interface Run {
  readonly exitCodes: number[];
  readonly requests: Record<string, unknown>[];
  readonly responses: { body: unknown; error: unknown }[];
  readonly logRecords: Record<string, unknown>[];
}

function frame(id: number, body: unknown, isResponse: boolean): Buffer {
  const payload = Buffer.from(encode(isResponse ? [id, body, null] : [id, body]));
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

/** Send `startup` as the first frame, answer each request with `reply`, and run to the end. */
async function runWith(
  bundle: Bundle,
  startup: unknown,
  reply: unknown = null,
  startupId = 0,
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
  commSock.write(frame(startupId, startup, true));

  const requests: Record<string, unknown>[] = [];
  const responses: Run["responses"] = [];
  const logChunks: Buffer[] = [];
  let pending: Buffer = Buffer.alloc(0);
  commSock.on("data", (chunk: Buffer) => {
    pending = Buffer.concat([pending, chunk]);
    while (pending.length >= 4) {
      const size = pending.readUInt32BE(0);
      if (pending.length < 4 + size) break;
      const parts = decode(pending.subarray(4, 4 + size)) as unknown[];
      pending = pending.subarray(4 + size);
      if (parts.length === 2) {
        requests.push(parts[1] as Record<string, unknown>);
        commSock.write(frame(parts[0] as number, reply, true));
      } else {
        responses.push({ body: parts[1], error: parts[2] });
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
  return { exitCodes, requests, responses, logRecords };
}

const hasLog = (run: Run, event: string, fields: Record<string, unknown> = {}): boolean =>
  run.logRecords.some(
    (record) =>
      record["event"] === `[ts-sdk.runtime] ${event}` &&
      Object.entries(fields).every(([key, value]) => record[key] === value),
  );

describe("the runtime started with a callback request", () => {
  it("runs a Dag callback and exits without a response when it succeeds", async () => {
    const seen: CallbackContext[] = [];
    const dag = new Dag("reports", {
      queue: "typescript",
      onFailureCallback: (ctx: CallbackContext) => void seen.push(ctx),
    });

    const run = await runWith(new Bundle(dag), DAG_FAILED);

    expect(seen).toHaveLength(1);
    expect(seen[0]).toMatchObject({ source: "dag", reason: "task_failure" });
    expect(run.exitCodes).toEqual([]);
    expect(run.responses).toEqual([]);
    expect(
      hasLog(run, "Received callback startup details", { type: "DagCallbackStartupDetails" }),
    ).toBe(true);
  });

  it("runs the retry functions of an interrupted task", async () => {
    const errors: (string | null)[] = [];
    const dag = new Dag("reports");
    dag.task("load", async () => undefined, {
      onRetryCallback: (ctx: CallbackContext) => void errors.push(ctx.error),
      onFailureCallback: () => void errors.push("failure"),
    })();

    const run = await runWith(new Bundle(dag), TASK_RETRY);

    expect(errors).toEqual(["heartbeat timeout"]);
    expect(run.exitCodes).toEqual([]);
    expect(run.responses).toEqual([]);
  });

  it("runs the function of a missed deadline by its name", async () => {
    const seen: CallbackContext[] = [];
    function escalate(ctx: CallbackContext): void {
      seen.push(ctx);
    }
    const dag = new Dag("reports", {
      queue: "typescript",
      deadline: [{ reference: deadlines.dagRunQueuedAt(), interval: 60, callback: escalate }],
    });

    const run = await runWith(new Bundle(dag), DEADLINE);

    expect(seen).toHaveLength(1);
    expect(seen[0]?.deadline?.id).toBe("dl-1");
    expect(run.exitCodes).toEqual([]);
  });

  it("exits 1 when a callback throws, after the others ran", async () => {
    const calls: string[] = [];
    function broken(): void {
      throw new Error("pager down");
    }
    const dag = new Dag("reports", {
      queue: "typescript",
      onFailureCallback: [broken, () => void calls.push("after")],
    });

    const run = await runWith(new Bundle(dag), DAG_FAILED);

    expect(calls).toEqual(["after"]);
    expect(run.exitCodes).toEqual([1]);
    expect(run.responses).toEqual([]);
    expect(
      run.logRecords.some((r) => r["callback"] === "broken" && r["error"] === "pager down"),
    ).toBe(true);
  });

  it.each([
    ["Dag", { ...DAG_FAILED, dag_id: "missing" }],
    ["task", { ...TASK_RETRY, ti: { ...TASK_RETRY.ti, task_id: "gone" } }],
    ["deadline function", { ...DEADLINE, path: "page" }],
  ])("exits 1 when the bundle does not hold the %s", async (_label, startup) => {
    const dag = new Dag("reports", { queue: "typescript" });
    dag.task("load", async () => undefined)();

    const run = await runWith(new Bundle(dag), startup);

    expect(run.exitCodes).toEqual([1]);
    expect(hasLog(run, "Cannot run the callbacks")).toBe(true);
  });

  it("exits 0 when the state has no function to run", async () => {
    const dag = new Dag("reports", { queue: "typescript", onSuccessCallback: () => undefined });

    const run = await runWith(new Bundle(dag), DAG_FAILED);

    expect(run.exitCodes).toEqual([]);
    expect(hasLog(run, "No callback function to run")).toBe(true);
  });

  it("lets a callback read a Variable and refuses a write before it reaches the supervisor", async () => {
    let value: string | null = null;
    let refused: unknown;
    const dag = new Dag("reports", {
      queue: "typescript",
      onFailureCallback: async () => {
        value = await getClient().getVariable("ops_channel");
        await getClient()
          .setXCom({ key: "k", value: 1 })
          .catch((err: unknown) => void (refused = err));
      },
    });

    const run = await runWith(new Bundle(dag), DAG_FAILED, {
      type: "VariableResult",
      key: "ops_channel",
      value: "#ops",
    });

    expect(value).toBe("#ops");
    expect(refused).toBeInstanceOf(CallbackClientError);
    expect(run.requests).toEqual([{ type: "GetVariable", key: "ops_channel" }]);
    expect(run.exitCodes).toEqual([]);
  });

  it("answers a first frame it cannot run with a protocol error that names the callback requests", async () => {
    const run = await runWith(new Bundle(new Dag("reports")), { type: "ErrorResponse" });

    expect(run.responses).toEqual([
      {
        body: null,
        error: {
          error: "protocol_error",
          detail: expect.stringContaining("or a callback request, got ErrorResponse"),
        },
      },
    ]);
  });
});
