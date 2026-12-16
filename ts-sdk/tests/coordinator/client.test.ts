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

import { EventEmitter } from "node:events";
import { afterEach, describe, it, expect, vi } from "vitest";
import { Asset, AssetAlias, type AssetLike } from "../../src/sdk/assets.js";
import type { AssetStateTarget } from "../../src/coordinator/assets.js";
import type { InletTarget } from "../../src/sdk/inlet-events.js";
import { ConnectionNotFoundError } from "../../src/sdk/client.js";
import { NEVER_EXPIRE } from "../../src/sdk/client-types.js";
import { ObjectStoragePath } from "../../src/sdk/object-storage-path.js";
import {
  createCoordinatorClient,
  RetryPolicyRequestError,
  type CoordinatorClientOptions,
} from "../../src/coordinator/client.js";
import { CommChannel } from "../../src/coordinator/comm-channel.js";
import { decodePayload, encodeRequest, encodeResponse } from "../../src/coordinator/frames.js";
import { describeError } from "../../src/coordinator/retry-eval.js";
import type { TaskClient } from "../../src/sdk/client.js";
import type { GetXComOpts, SetXComOpts } from "../../src/sdk/client-types.js";
import type { DagRun, TaskContext } from "../../src/sdk/task.js";

const RETENTION_ENV_VAR = "AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS";

function fakeComm(frames: { body: unknown; error?: unknown }[]): CommChannel {
  let i = 0;
  return {
    request: async () => frames[i++],
  } as unknown as CommChannel;
}

const FAKE_DAG_RUN: DagRun = {
  dagId: "d",
  runId: "r",
  logicalDate: null,
  dataIntervalStart: null,
  dataIntervalEnd: null,
  runAfter: new Date("2026-01-01T00:00:00Z"),
  runType: "manual",
  conf: {},
  startDate: null,
  clearNumber: 0,
  partitionKey: null,
  partitionDate: null,
  triggeringUserName: null,
  note: null,
};

const FAKE_CTX: TaskContext = {
  ti: {
    taskId: "t",
    mapIndex: -1,
    expandedTiCount: null,
    tryNumber: 1,
    taskRescheduleCount: 0,
    maxTries: 0,
    startDate: new Date("2026-01-01T00:00:00Z"),
    dagRun: FAKE_DAG_RUN,
    params: {},
    dagId: "d",
    runId: "r",
  },
  dagRun: FAKE_DAG_RUN,
  signal: new AbortController().signal,
  outletEvents: () => {
    throw new Error("outletEvents is not under test here");
  },
  triggeringAssetEvents: () => {
    throw new Error("triggeringAssetEvents is not under test here");
  },
};

const FAKE_TI_ID = "01890f3e-0000-7000-8000-000000000001";

function client(frames: { body: unknown; error?: unknown }[]) {
  return createCoordinatorClient(fakeComm(frames), FAKE_CTX, FAKE_TI_ID);
}

const MAPPED_CTX: TaskContext = { ...FAKE_CTX, ti: { ...FAKE_CTX.ti, mapIndex: 3 } };

type XComOpts = Pick<SetXComOpts, "key" | "dagId" | "runId" | "taskId" | "mapIndex">;

/** Each XCom call that takes a target, with the reply the supervisor gives it. */
const XCOM_CALLS = [
  [
    "getXCom",
    { type: "XComResult", key: "k", value: null },
    // getXCom requires a taskId; a case may still override it.
    (c: TaskClient, o: XComOpts) => c.getXCom({ taskId: "up", ...o } as GetXComOpts),
  ],
  ["setXCom", null, (c: TaskClient, o: XComOpts) => c.setXCom({ ...o, value: 1 })],
] as const;

/** Captures the request bodies sent, answering each one with `reply`. */
function recordingClient(
  reply: unknown = null,
  ctx: TaskContext = FAKE_CTX,
  options: CoordinatorClientOptions = {},
) {
  const sent: Record<string, unknown>[] = [];
  const comm = {
    request: async (body: Record<string, unknown>) => {
      sent.push(body);
      return { body: reply };
    },
  } as unknown as CommChannel;
  return { client: createCoordinatorClient(comm, ctx, FAKE_TI_ID, null, options), sent };
}

describe("getVariable not-found contract", () => {
  it("returns null for the exact VARIABLE_NOT_FOUND code", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "VARIABLE_NOT_FOUND" } }]);
    expect(await c.getVariable("x")).toBeNull();
  });

  it("throws for a non-not-found ErrorResponse", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } }]);
    await expect(c.getVariable("x")).rejects.toThrow(/API_SERVER_ERROR/);
  });

  it("does NOT treat a value that merely contains 'NOT_FOUND' as absence", async () => {
    const c = client([{ body: { type: "VariableResult", key: "x", value: "NOT_FOUND_LOL" } }]);
    expect(await c.getVariable("x")).toBe("NOT_FOUND_LOL");
  });

  it("does NOT treat an error code merely containing the substring as not-found", async () => {
    // "SOMETHING_NOT_FOUND_ISH" is not in the exact set → must throw.
    const c = client([{ body: { type: "ErrorResponse", error: "SOMETHING_NOT_FOUND_ISH" } }]);
    await expect(c.getVariable("x")).rejects.toThrow();
  });
});

describe("getVariableOrThrow", () => {
  it("returns the value when present", async () => {
    const c = client([{ body: { type: "VariableResult", key: "x", value: "v" } }]);
    expect(await c.getVariableOrThrow("x")).toBe("v");
  });

  it("throws VariableNotFoundError on missing key", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "VARIABLE_NOT_FOUND" } }]);
    await expect(c.getVariableOrThrow("x")).rejects.toThrow(/Variable not found: x/);
  });
});

describe("setVariable", () => {
  it("sends the description the caller gave", async () => {
    const { client: c, sent } = recordingClient();

    await c.setVariable("threshold", "42", "rows above this take the slow path");

    expect(sent[0]).toEqual({
      type: "PutVariable",
      key: "threshold",
      value: "42",
      description: "rows above this take the slow path",
    });
  });

  it("sends description as null when the caller gives none", async () => {
    const { client: c, sent } = recordingClient();

    await c.setVariable("threshold", "42");

    expect(sent[0]).toEqual({
      type: "PutVariable",
      key: "threshold",
      value: "42",
      description: null,
    });
  });

  it.each([
    ["null", null],
    ["undefined", undefined],
    ["number", 42],
  ])("rejects a %s value without sending a request", async (_label, value) => {
    const { client: c, sent } = recordingClient();
    // @ts-expect-error exercising the runtime guard against an untyped caller.
    await expect(c.setVariable("threshold", value)).rejects.toThrow(TypeError);
    expect(sent).toHaveLength(0);
  });
});

describe("deleteVariable", () => {
  it("sends DeleteVariable and resolves on the supervisor's OKResponse", async () => {
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await expect(c.deleteVariable("threshold")).resolves.toBeUndefined();

    expect(sent[0]).toEqual({ type: "DeleteVariable", key: "threshold" });
  });
});

describe("skipDownstreamTasks", () => {
  it("sends SkipDownstreamTasks with the task ids", async () => {
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await c.skipDownstreamTasks(["load_fallback"]);

    expect(sent).toEqual([{ type: "SkipDownstreamTasks", tasks: ["load_fallback"] }]);
  });

  it("sends nothing for an empty list", async () => {
    const { client: c, sent } = recordingClient();

    await c.skipDownstreamTasks([]);

    expect(sent).toEqual([]);
  });
});

describe("writes do not read a supervisor 404 as absence", () => {
  it.each([
    ["setVariable", "PutVariable", (c: TaskClient) => c.setVariable("k", "v")],
    ["deleteVariable", "DeleteVariable", (c: TaskClient) => c.deleteVariable("k")],
    ["setXCom", "SetXCom", (c: TaskClient) => c.setXCom({ key: "k", value: 1 })],
    [
      "taskStateStore.set",
      "SetTaskStateStore",
      (c: TaskClient) => c.taskStateStore.set("k", 1, { retention: 60 }),
    ],
    [
      "taskStateStore.delete",
      "DeleteTaskStateStore",
      (c: TaskClient) => c.taskStateStore.delete("k"),
    ],
    ["taskStateStore.clear", "ClearTaskStateStore", (c: TaskClient) => c.taskStateStore.clear()],
  ])("%s rejects", async (_name, op, call) => {
    const c = client([
      { body: null, error: { error: "API_SERVER_ERROR", detail: { status_code: 404 } } },
    ]);
    await expect(call(c)).rejects.toThrow(`${op} failed: API_SERVER_ERROR`);
  });
});

describe("getXCom not-found contract", () => {
  it("returns null for the exact XCOM_NOT_FOUND code", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "XCOM_NOT_FOUND" } }]);
    expect(await c.getXCom({ key: "k", taskId: "up" })).toBeNull();
  });
});

describe("XCom key", () => {
  it("defaults to return_value for getXCom and setXCom", async () => {
    const { client: c, sent } = recordingClient({
      type: "XComResult",
      key: "return_value",
      value: 1,
    });

    await c.getXCom({ taskId: "up" });
    await c.setXCom({ value: 1 });

    expect(sent.map((m) => [m.type, m.key])).toEqual([
      ["GetXCom", "return_value"],
      ["SetXCom", "return_value"],
    ]);
  });
});

describe("getXCom map index", () => {
  it("defaults to null, even for the running task's own XCom", async () => {
    const { client: c, sent } = recordingClient(
      { type: "XComResult", key: "k", value: null },
      MAPPED_CTX,
    );

    await c.getXCom({ key: "k", taskId: "t" });

    expect(sent[0]).toMatchObject({ task_id: "t", map_index: null });
  });

  it("rejects a missing taskId without sending a request", async () => {
    const { client: c, sent } = recordingClient({ type: "XComResult", key: "k", value: null });

    await expect(c.getXCom({ key: "k" } as GetXComOpts)).rejects.toThrow(TypeError);

    expect(sent).toHaveLength(0);
  });

  it("sends a map index as given", async () => {
    const { client: c, sent } = recordingClient({ type: "XComResult", key: "k", value: null });

    await c.getXCom({ key: "k", taskId: "up", mapIndex: -1 });
    await c.getXCom({ key: "k", taskId: "up", mapIndex: 2 });

    expect(sent.map((m) => m.map_index)).toEqual([-1, 2]);
  });

  it("returns a mapped task's result as an array", async () => {
    const c = client([{ body: { type: "XComResult", key: "k", value: [1, 2] } }]);

    expect(await c.getXCom({ key: "k", taskId: "up" })).toEqual([1, 2]);
  });
});

describe("getXComEntry", () => {
  // `getXCom` answers null for an absent row and a stored null alike, which is
  // the friendlier shape for handler code but cannot drive a decision between
  // the two. Argument binding needs both: an upstream that pushed no output
  // fails the task, while one that pushed null binds null.
  it("reports an absent row as not found", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "XCOM_NOT_FOUND" } }]);
    expect(await c.getXComEntry({ key: "k", taskId: "up" })).toEqual({ found: false, value: null });
  });

  it("reports a stored null as found", async () => {
    const c = client([{ body: { type: "XComResult", key: "k", value: null } }]);
    expect(await c.getXComEntry({ key: "k", taskId: "up" })).toEqual({ found: true, value: null });
  });

  it("reports a stored value as found", async () => {
    const c = client([{ body: { type: "XComResult", key: "k", value: { orders: 12 } } }]);
    expect(await c.getXComEntry({ key: "k", taskId: "up" })).toEqual({
      found: true,
      value: { orders: 12 },
    });
  });

  it("is what getXCom reads, so both see one round-trip", async () => {
    const c = client([{ body: { type: "XComResult", key: "k", value: false } }]);
    // `false` also pins that getXCom's `?? null` does not flatten a falsy value.
    expect(await c.getXCom({ key: "k", taskId: "up" })).toBe(false);
  });
});

const PATH_ENVELOPE = {
  __classname__: "airflow.sdk.io.path.ObjectStoragePath",
  __version__: 1,
  __data__: { path: "s3://aws_default@demo/reports/a.json", conn_id: "aws_default", kwargs: {} },
};

describe("an ObjectStoragePath as an XCom value", () => {
  const OTHER_ENVELOPE = { __classname__: "datetime.datetime", __version__: 2, __data__: {} };

  it("is what getXCom returns for the envelope Python pushed", async () => {
    const c = client([{ body: { type: "XComResult", key: "k", value: PATH_ENVELOPE } }]);

    const value = await c.getXCom({ key: "k", taskId: "up" });

    expect(value).toBeInstanceOf(ObjectStoragePath);
    expect(String(value)).toBe("s3://aws_default@demo/reports/a.json");
  });

  it("is found by getXComEntry, even inside a list", async () => {
    const c = client([{ body: { type: "XComResult", key: "k", value: [PATH_ENVELOPE] } }]);

    const entry = await c.getXComEntry({ key: "k", taskId: "up" });

    expect(entry.found).toBe(true);
    expect((entry.value as unknown[])[0]).toBeInstanceOf(ObjectStoragePath);
  });

  it("leaves an envelope of another class as the object it arrived as", async () => {
    const c = client([{ body: { type: "XComResult", key: "k", value: OTHER_ENVELOPE } }]);

    expect(await c.getXCom({ key: "k", taskId: "up" })).toEqual(OTHER_ENVELOPE);
  });

  it("is read from a sequence item and a sequence slice", async () => {
    const c = client([
      { body: { type: "XComSequenceIndexResult", root: PATH_ENVELOPE } },
      { body: { type: "XComSequenceSliceResult", root: [PATH_ENVELOPE, 3] } },
    ]);
    const opts = { key: "return_value", taskId: "up" };

    expect((await c.getXComSequenceItem({ ...opts, offset: 0 })).value).toBeInstanceOf(
      ObjectStoragePath,
    );
    const [first, second] = await c.getXComSequenceSlice(opts);
    expect(first).toBeInstanceOf(ObjectStoragePath);
    expect(second).toBe(3);
  });

  it("is sent by setXCom as the envelope Python reads", async () => {
    const { client: c, sent } = recordingClient();

    await c.setXCom({
      key: "return_value",
      value: { files: [new ObjectStoragePath("s3://aws_default@demo/reports/a.json")] },
    });

    // What the supervisor reads is the frame the request is written as.
    const frame = decodePayload(encodeRequest(0, sent[0]).subarray(4));
    expect(frame.body).toMatchObject({ type: "SetXCom", value: { files: [PATH_ENVELOPE] } });
  });
});

describe("client is bound to TaskContext", () => {
  it("defaults dag/task/run + map_index from ctx; allows override", async () => {
    const sent: Record<string, unknown>[] = [];
    const recordingComm = {
      request: async (b: Record<string, unknown>) => {
        sent.push(b);
        return { body: null };
      },
    } as unknown as CommChannel;
    const c = createCoordinatorClient(recordingComm, FAKE_CTX, FAKE_TI_ID);

    await c.setXCom({ key: "echo", value: 1 });
    await c.setXCom({
      key: "echo",
      value: 2,
      dagId: "other",
      taskId: "up",
      runId: "rX",
    });

    expect(sent[0]).toMatchObject({
      type: "SetXCom",
      key: "echo",
      value: 1,
      dag_id: "d",
      task_id: "t",
      run_id: "r",
      map_index: null,
    });
    expect(sent[1]).toMatchObject({
      dag_id: "other",
      task_id: "up",
      run_id: "rX",
    });
  });

  it("defaults getXCom dag and run from ctx with snake_case wire names", async () => {
    const sent: Record<string, unknown>[] = [];
    const recordingComm = {
      request: async (b: Record<string, unknown>) => {
        sent.push(b);
        return { body: { type: "XComResult", key: b.key, value: null } };
      },
    } as unknown as CommChannel;
    // A mapped ctx, to prove getXCom does not default to the running task's map index.
    const mappedCtx: TaskContext = { ...FAKE_CTX, ti: { ...FAKE_CTX.ti, mapIndex: 3 } };
    const c = createCoordinatorClient(recordingComm, mappedCtx, FAKE_TI_ID);

    await c.getXCom({ key: "k", taskId: "up" });

    expect(sent[0]).toEqual({
      type: "GetXCom",
      key: "k",
      dag_id: "d",
      task_id: "up",
      run_id: "r",
      map_index: null,
      include_prior_dates: false,
    });
  });

  it("maps camelCase public XCom options to snake_case supervisor fields", async () => {
    const sent: Record<string, unknown>[] = [];
    const recordingComm = {
      request: async (b: Record<string, unknown>) => {
        sent.push(b);
        // setXCom expects body=null; getXCom expects an XComResult.
        return b.type === "GetXCom"
          ? { body: { type: "XComResult", key: b.key, value: null } }
          : { body: null };
      },
    } as unknown as CommChannel;
    // ctx with a real map index, to prove -1 from opts wins over a
    // mapped ctx value (caller is explicitly asking "the non-mapped row").
    const mappedCtx: TaskContext = { ...FAKE_CTX, ti: { ...FAKE_CTX.ti, mapIndex: 3 } };
    const c = createCoordinatorClient(recordingComm, mappedCtx, FAKE_TI_ID);

    await c.setXCom({ key: "k", value: 1, mapIndex: -1 });
    await c.setXCom({ key: "k", value: 2, mapIndex: null });
    await c.getXCom({
      key: "k",
      dagId: "other_dag",
      taskId: "upstream",
      runId: "manual__1",
      mapIndex: 2,
      includePriorDates: true,
    });
    await c.setXCom({ key: "k", value: 3, mapIndex: 5 });

    expect(sent[0]).toMatchObject({ type: "SetXCom", map_index: null });
    expect(sent[1]).toMatchObject({ type: "SetXCom", map_index: null });
    expect(sent[2]).toMatchObject({
      type: "GetXCom",
      dag_id: "other_dag",
      task_id: "upstream",
      run_id: "manual__1",
      map_index: 2,
      include_prior_dates: true,
    });
    expect(sent[3]).toMatchObject({ type: "SetXCom", map_index: 5 });
  });
});

describe("setXCom map index default", () => {
  it.each([
    ["the running task", {}, 3],
    ["the running task named explicitly", { dagId: "d", taskId: "t", runId: "r" }, 3],
    ["another task", { taskId: "extract" }, null],
    ["another Dag", { dagId: "other_dag" }, null],
    ["another run", { runId: "manual__1" }, null],
    ["another task with an explicit mapIndex", { taskId: "extract", mapIndex: 2 }, 2],
    ["another task with mapIndex 0", { taskId: "extract", mapIndex: 0 }, 0],
    ["the running task with mapIndex null", { mapIndex: null }, null],
    ["the running task with null target ids", { dagId: null, taskId: null, runId: null }, 3],
  ] as [string, Omit<XComOpts, "key">, number | null][])(
    "from a mapped task targeting %s sends map_index %s",
    async (_label, target, expected) => {
      const { client: c, sent } = recordingClient(null, MAPPED_CTX);

      await c.setXCom({ key: "k", value: 1, ...target });

      expect(sent[0]).toMatchObject({ map_index: expected });
    },
  );
});

describe("setXCom Dag result flag", () => {
  const RESULT = { returnsDagResult: true };

  it.each([
    ["the running task", {}],
    ["the running task named explicitly", { dagId: "d", taskId: "t", runId: "r" }],
    ["the running task with null target ids", { dagId: null, taskId: null, runId: null }],
  ] as [string, Omit<XComOpts, "key">][])(
    "marks an XCom written for %s",
    async (_label, target) => {
      const { client: c, sent } = recordingClient(null, FAKE_CTX, RESULT);

      await c.setXCom({ key: "return_value", value: 16, ...target });

      expect(sent[0]).toMatchObject({ type: "SetXCom", dag_result: true });
    },
  );

  it.each([
    ["another task", { taskId: "extract" }],
    ["another Dag", { dagId: "other_dag" }],
    ["another run", { runId: "manual__1" }],
  ] as [string, Omit<XComOpts, "key">][])(
    "leaves an XCom written for %s unmarked",
    async (_label, target) => {
      const { client: c, sent } = recordingClient(null, FAKE_CTX, RESULT);

      await c.setXCom({ key: "k", value: 1, ...target });

      expect(sent[0]).not.toHaveProperty("dag_result");
    },
  );

  it.each([
    ["without options", {}],
    ["with the flag false", { returnsDagResult: false }],
  ])("sends no flag %s", async (_label, options) => {
    const { client: c, sent } = recordingClient(null, FAKE_CTX, options);

    await c.setXCom({ key: "return_value", value: 16 });

    expect(sent[0]).not.toHaveProperty("dag_result");
  });

  it("marks an instance of a mapped task along with its map index", async () => {
    const { client: c, sent } = recordingClient(null, MAPPED_CTX, RESULT);

    await c.setXCom({ key: "return_value", value: 16 });

    expect(sent[0]).toMatchObject({ dag_result: true, map_index: 3 });
  });
});

describe("XCom key and map index guards", () => {
  describe.each(XCOM_CALLS)("%s", (_name, reply, call) => {
    it.each([
      ["an empty key", { key: "" }, RangeError],
      ["a numeric key", { key: 1 }, TypeError],
      ["a fractional mapIndex", { key: "k", mapIndex: 1.5 }, RangeError],
      ["a NaN mapIndex", { key: "k", mapIndex: Number.NaN }, RangeError],
      ["an Infinity mapIndex", { key: "k", mapIndex: Number.POSITIVE_INFINITY }, RangeError],
      ["a string mapIndex", { key: "k", mapIndex: "1" }, TypeError],
      ["a numeric dagId", { key: "k", dagId: 1 }, TypeError],
      ["a numeric taskId", { key: "k", taskId: 1 }, TypeError],
      ["an empty runId", { key: "k", runId: "" }, RangeError],
    ] as [string, unknown, ErrorConstructor][])(
      "rejects %s without sending a request",
      async (_label, opts, errorType) => {
        const { client: c, sent } = recordingClient(reply);

        await expect(call(c, opts as XComOpts)).rejects.toThrow(errorType);

        expect(sent).toHaveLength(0);
      },
    );
  });
});

describe("getConnection", () => {
  it("maps wire snake_case connection fields to public camelCase fields", async () => {
    const c = client([
      {
        body: {
          type: "ConnectionResult",
          conn_id: "warehouse",
          conn_type: "postgres",
          host: "db.local",
          schema: "analytics",
          login: "airflow",
          password: "secret",
          port: 5432,
          extra: "{}",
        },
      },
    ]);

    await expect(c.getConnection("warehouse")).resolves.toEqual({
      id: "warehouse",
      type: "postgres",
      host: "db.local",
      schema: "analytics",
      login: "airflow",
      password: "secret",
      port: 5432,
      extra: "{}",
    });
  });

  it("coerces absent optional wire fields to null public fields", async () => {
    const c = client([
      { body: { type: "ConnectionResult", conn_id: "bare", conn_type: "generic" } },
    ]);

    await expect(c.getConnection("bare")).resolves.toEqual({
      id: "bare",
      type: "generic",
      host: null,
      schema: null,
      login: null,
      password: null,
      port: null,
      extra: null,
    });
  });

  it("returns null for missing connections", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "CONNECTION_NOT_FOUND" } }]);
    expect(await c.getConnection("missing")).toBeNull();
  });
});

describe("getConnectionOrThrow", () => {
  it("returns the connection when present", async () => {
    const c = client([
      { body: { type: "ConnectionResult", conn_id: "warehouse", conn_type: "postgres" } },
    ]);

    await expect(c.getConnectionOrThrow("warehouse")).resolves.toMatchObject({
      id: "warehouse",
      type: "postgres",
    });
  });

  it("throws ConnectionNotFoundError on a missing connection", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "CONNECTION_NOT_FOUND" } }]);
    const result = c.getConnectionOrThrow("missing");
    await expect(result).rejects.toThrow(ConnectionNotFoundError);
    await expect(result).rejects.toThrow(/Connection not found: missing/);
  });

  it("propagates non-not-found errors instead of ConnectionNotFoundError", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } }]);
    await expect(c.getConnectionOrThrow("warehouse")).rejects.toThrow(/API_SERVER_ERROR/);
  });
});

describe("getPreviousSuccessfulDagRun", () => {
  it("sends GetPrevSuccessfulDagRun with the bound ti_id and maps the dates", async () => {
    const { client: c, sent } = recordingClient({
      type: "PrevSuccessfulDagRunResult",
      data_interval_start: "2026-03-01T00:00:00Z",
      data_interval_end: "2026-03-02T00:00:00Z",
      start_date: "2026-03-02T00:00:05Z",
      end_date: "2026-03-02T00:01:00Z",
    });

    await expect(c.getPreviousSuccessfulDagRun()).resolves.toEqual({
      dataIntervalStart: new Date("2026-03-01T00:00:00Z"),
      dataIntervalEnd: new Date("2026-03-02T00:00:00Z"),
      startDate: new Date("2026-03-02T00:00:05Z"),
      endDate: new Date("2026-03-02T00:01:00Z"),
    });

    expect(sent).toEqual([{ type: "GetPrevSuccessfulDagRun", ti_id: FAKE_TI_ID }]);
  });

  it("keeps a missing data interval as null on a run that has dates", async () => {
    const c = client([
      {
        body: {
          type: "PrevSuccessfulDagRunResult",
          data_interval_start: null,
          start_date: "2026-03-02T00:00:05Z",
          end_date: "2026-03-02T00:01:00Z",
        },
      },
    ]);

    await expect(c.getPreviousSuccessfulDagRun()).resolves.toEqual({
      dataIntervalStart: null,
      dataIntervalEnd: null,
      startDate: new Date("2026-03-02T00:00:05Z"),
      endDate: new Date("2026-03-02T00:01:00Z"),
    });
  });

  it.each([
    ["every field left out", { type: "PrevSuccessfulDagRunResult" }],
    [
      "every field null",
      {
        type: "PrevSuccessfulDagRunResult",
        data_interval_start: null,
        data_interval_end: null,
        start_date: null,
        end_date: null,
      },
    ],
  ])("returns null when there is no previous run: %s", async (_label, body) => {
    const c = client([{ body }]);
    expect(await c.getPreviousSuccessfulDagRun()).toBeNull();
  });

  it("throws on a date it cannot parse", async () => {
    const c = client([{ body: { type: "PrevSuccessfulDagRunResult", end_date: "yesterday" } }]);
    await expect(c.getPreviousSuccessfulDagRun()).rejects.toThrow(/unparsable end_date/);
  });

  it("throws on an error reply and on an unexpected reply type", async () => {
    await expect(
      client([
        { body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } },
      ]).getPreviousSuccessfulDagRun(),
    ).rejects.toThrow(/API_SERVER_ERROR/);
    await expect(
      client([{ body: { type: "OKResponse", ok: true } }]).getPreviousSuccessfulDagRun(),
    ).rejects.toThrow(/unexpected response type/);
  });
});

describe("getTaskRescheduleStartDate", () => {
  it("sends GetTaskRescheduleStartDate with the bound ti_id and the try number", async () => {
    const ctx: TaskContext = { ...FAKE_CTX, ti: { ...FAKE_CTX.ti, tryNumber: 3 } };
    const { client: c, sent } = recordingClient(
      { type: "TaskRescheduleStartDate", start_date: "2026-03-02T00:00:05Z" },
      ctx,
    );

    await expect(c.getTaskRescheduleStartDate()).resolves.toEqual(new Date("2026-03-02T00:00:05Z"));

    expect(sent).toEqual([
      { type: "GetTaskRescheduleStartDate", ti_id: FAKE_TI_ID, try_number: 3 },
    ]);
  });

  it("asks for the try it is given in place of the current one", async () => {
    const ctx: TaskContext = { ...FAKE_CTX, ti: { ...FAKE_CTX.ti, tryNumber: 3 } };
    const { client: c, sent } = recordingClient(
      { type: "TaskRescheduleStartDate", start_date: null },
      ctx,
    );

    await expect(c.getTaskRescheduleStartDate(2)).resolves.toBeNull();

    expect(sent).toEqual([
      { type: "GetTaskRescheduleStartDate", ti_id: FAKE_TI_ID, try_number: 2 },
    ]);
  });

  it("reads the msgpack timestamp the supervisor sends for a date-time", async () => {
    // msgspec encodes a datetime as the msgpack timestamp extension, which decodes to a Date.
    const frame = decodePayload(
      Buffer.from(
        encodeResponse(1, {
          type: "TaskRescheduleStartDate",
          start_date: new Date("2026-03-04T05:06:07Z"),
        }).subarray(4),
      ),
    );

    await expect(client([frame]).getTaskRescheduleStartDate()).resolves.toEqual(
      new Date("2026-03-04T05:06:07Z"),
    );
  });

  it("returns null for a task instance that was never rescheduled", async () => {
    const c = client([{ body: { type: "TaskRescheduleStartDate", start_date: null } }]);
    expect(await c.getTaskRescheduleStartDate()).toBeNull();
  });

  it("throws on a date it cannot parse", async () => {
    await expect(
      client([
        { body: { type: "TaskRescheduleStartDate", start_date: "yesterday" } },
      ]).getTaskRescheduleStartDate(),
    ).rejects.toThrow(/reschedule start date is not a date-time/);
    await expect(
      client([
        { body: { type: "TaskRescheduleStartDate", start_date: 12 } },
      ]).getTaskRescheduleStartDate(),
    ).rejects.toThrow(/reschedule start date is not a date-time/);
  });

  it("throws on an error reply and on an unexpected reply type", async () => {
    await expect(
      client([
        {
          body: { type: "ErrorResponse", error: "API_SERVER_ERROR", detail: { status_code: 404 } },
        },
      ]).getTaskRescheduleStartDate(),
    ).rejects.toThrow(/API_SERVER_ERROR/);
    await expect(
      client([{ body: { type: "OKResponse", ok: true } }]).getTaskRescheduleStartDate(),
    ).rejects.toThrow(/unexpected response type/);
  });
});

describe("evaluateRetryPolicy", () => {
  class RateLimitError extends Error {}

  const REF = {
    path: "airflow.providers.common.ai.policies.retry.LLMRetryPolicy",
    kwargs: { llm_conn_id: "pydanticai_default", timeout: 10 },
  };

  function askingClient(frame: { body: unknown; error?: unknown }) {
    const requests: { body: unknown; opts: unknown }[] = [];
    const comm = {
      request: async (body: unknown, opts?: unknown) => {
        requests.push({ body, opts });
        return frame;
      },
    } as unknown as CommChannel;
    return { client: createCoordinatorClient(comm, FAKE_CTX, FAKE_TI_ID), requests };
  }

  const decided = (fields: Record<string, unknown>) => ({
    body: { type: "RetryDecisionResult", ...fields },
  });

  it("sends the language, the error and the reference, and waits for as long as Airflow takes", async () => {
    const { client, requests } = askingClient(decided({ action: "default" }));
    const error = new RateLimitError("429 slow down");

    await client.evaluateRetryPolicy(REF, describeError(error));

    expect(requests).toEqual([
      {
        body: {
          type: "EvaluateRetryPolicy",
          error: {
            language: "typescript",
            error_types: ["RateLimitError", "Error"],
            message: "429 slow down",
            stack: error.stack,
          },
          ref: REF,
        },
        opts: { timeoutMs: null },
      },
    ]);
  });

  it("sends the type of a thrown value that is not an Error, with no stack", async () => {
    const { client, requests } = askingClient(decided({ action: "default" }));

    await client.evaluateRetryPolicy({ path: "my_policies.P", kwargs: {} }, describeError("boom"));

    expect(requests[0]!.body).toMatchObject({
      error: { error_types: ["string"], message: "boom", stack: null },
      ref: { path: "my_policies.P", kwargs: {} },
    });
  });

  it.each([
    [
      "retry",
      { action: "retry", retry_delay_seconds: 2, reason: "transient" },
      { action: "retry", delay: 2, reason: "transient" },
    ],
    [
      "fail",
      { action: "fail", reason: "not transient" },
      { action: "fail", reason: "not transient" },
    ],
    ["default", { action: "default" }, { action: "default" }],
    [
      "default with a reason",
      { action: "default", reason: "retry policy timed out" },
      { action: "default", reason: "retry policy timed out" },
    ],
    [
      "reschedule",
      { action: "reschedule", retry_delay_seconds: 30, max_reschedules: 3, reason: "busy" },
      { action: "reschedule", delay: 30, maxReschedules: 3, reason: "busy" },
    ],
    [
      "reschedule by time",
      { action: "reschedule", reschedule_timeout_seconds: 3600 },
      { action: "reschedule", rescheduleTimeout: 3600 },
    ],
  ])("answers the %s decision", async (_name, wire, expected) => {
    const { client } = askingClient(decided(wire));

    const decision = await client.evaluateRetryPolicy(REF, describeError(new Error("x")));

    expect(decision).toEqual(expected);
    expect(Object.isFrozen(decision)).toBe(true);
  });

  it("reads a field Airflow sends as null as absent", async () => {
    const { client } = askingClient(
      decided({
        action: "retry",
        retry_delay_seconds: null,
        reason: null,
        max_reschedules: null,
        reschedule_timeout_seconds: null,
      }),
    );

    expect(await client.evaluateRetryPolicy(REF, describeError(new Error("x")))).toEqual({
      action: "retry",
    });
  });

  it.each([
    ["a reschedule with no bound", { action: "reschedule" }],
    ["a delay on a fail", { action: "fail", retry_delay_seconds: 1 }],
    ["a negative delay", { action: "retry", retry_delay_seconds: -1 }],
    ["an unknown action", { action: "explode" }],
    ["max_reschedules on a retry", { action: "retry", max_reschedules: 2 }],
  ])("takes %s for default", async (_name, fields) => {
    const { client } = askingClient(decided(fields));

    expect(await client.evaluateRetryPolicy(REF, describeError(new Error("x")))).toEqual({
      action: "default",
      reason: "invalid decision",
    });
  });

  it("rejects with the message of an ErrorResponse body", async () => {
    const { client } = askingClient({
      body: { type: "ErrorResponse", error: "GENERIC_ERROR", detail: { message: "no sidecar" } },
    });

    const rejected = client.evaluateRetryPolicy(REF, describeError(new Error("x")));

    await expect(rejected).rejects.toBeInstanceOf(RetryPolicyRequestError);
    await expect(rejected).rejects.toThrowError("no sidecar");
  });

  it("names the error code when the supervisor gives no message", async () => {
    const { client } = askingClient({ body: null, error: { error: "API_SERVER_ERROR" } });

    const rejected = client.evaluateRetryPolicy(REF, describeError(new Error("x")));

    await expect(rejected).rejects.toBeInstanceOf(RetryPolicyRequestError);
    await expect(rejected).rejects.toThrowError("EvaluateRetryPolicy failed: API_SERVER_ERROR");
  });

  it("rejects on any other reply", async () => {
    const { client } = askingClient({ body: { type: "XComResult", key: "k", value: 1 } });

    const rejected = client.evaluateRetryPolicy(REF, describeError(new Error("x")));

    await expect(rejected).rejects.toBeInstanceOf(RetryPolicyRequestError);
    await expect(rejected).rejects.toThrowError("unexpected response type");
  });

  it("rejects when the request cannot be sent, keeping the cause", async () => {
    const cause = new Error("Comm channel closed");
    const comm = {
      request: async () => {
        throw cause;
      },
    } as unknown as CommChannel;
    const client = createCoordinatorClient(comm, FAKE_CTX, FAKE_TI_ID);

    const rejected = client.evaluateRetryPolicy(REF, describeError(new Error("x")));

    await expect(rejected).rejects.toBeInstanceOf(RetryPolicyRequestError);
    await expect(rejected).rejects.toMatchObject({ cause });
  });

  it("awaits an answer that takes longer than the usual request timeout", async () => {
    vi.useFakeTimers();
    try {
      class FakeSocket extends EventEmitter {
        write = vi.fn(() => true);
        end = vi.fn();
        destroy = vi.fn();
      }
      const sock = new FakeSocket();
      const channel = new (
        CommChannel as unknown as new (sock: FakeSocket, logs: null) => CommChannel
      )(sock, null);
      const client = createCoordinatorClient(channel, FAKE_CTX, FAKE_TI_ID);

      const pending = client.evaluateRetryPolicy(REF, describeError(new Error("x")));
      const settled = vi.fn();
      pending.then(settled, settled);
      await vi.advanceTimersByTimeAsync(10 * 60_000);
      expect(settled).not.toHaveBeenCalled();

      sock.emit(
        "data",
        encodeResponse(0, {
          type: "RetryDecisionResult",
          action: "fail",
          reason: "LLMRetryPolicy: schema mismatch, not transient",
        }),
      );

      await expect(pending).resolves.toEqual({
        action: "fail",
        reason: "LLMRetryPolicy: schema mismatch, not transient",
      });
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("setDagRunNote", () => {
  it("sends UpdateDagRunNote with the bound ti_id and the note", async () => {
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await expect(c.setDagRunNote("loaded 12 rows")).resolves.toBeUndefined();

    expect(sent).toEqual([{ type: "UpdateDagRunNote", ti_id: FAKE_TI_ID, note: "loaded 12 rows" }]);
  });

  it("sends an empty string, which removes the note", async () => {
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await c.setDagRunNote("");

    expect(sent[0]).toMatchObject({ type: "UpdateDagRunNote", note: "" });
  });

  it("accepts a note of exactly 1000 characters, counting a character outside the BMP once", async () => {
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });
    const note = "\u{1F600}".repeat(1000);

    await c.setDagRunNote(note);

    expect(sent).toHaveLength(1);
  });

  it("rejects a note over 1000 characters without sending a request", async () => {
    const { client: c, sent } = recordingClient();
    await expect(c.setDagRunNote("x".repeat(1001))).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });

  it.each([
    ["null", null],
    ["undefined", undefined],
    ["number", 42],
  ])("rejects a %s note without sending a request", async (_label, note) => {
    const { client: c, sent } = recordingClient();
    // @ts-expect-error exercising the runtime guard against an untyped caller.
    await expect(c.setDagRunNote(note)).rejects.toThrow(TypeError);
    expect(sent).toHaveLength(0);
  });

  it("throws on an error reply", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } }]);
    await expect(c.setDagRunNote("x")).rejects.toThrow(/UpdateDagRunNote failed: API_SERVER_ERROR/);
  });
});

describe("setRenderedMapIndex", () => {
  it("sends SetRenderedMapIndex with the label", async () => {
    const { client: c, sent } = recordingClient(null, MAPPED_CTX);

    await expect(c.setRenderedMapIndex("a.csv")).resolves.toBeUndefined();

    expect(sent).toEqual([{ type: "SetRenderedMapIndex", rendered_map_index: "a.csv" }]);
  });

  it("sends the label unchanged, whitespace and all", async () => {
    const { client: c, sent } = recordingClient(null, MAPPED_CTX);

    await c.setRenderedMapIndex(" eu / uk ");

    expect(sent[0]).toMatchObject({ rendered_map_index: " eu / uk " });
  });

  it("sends every call, so the last label wins at the supervisor", async () => {
    const { client: c, sent } = recordingClient(null, MAPPED_CTX);

    await c.setRenderedMapIndex("first");
    await c.setRenderedMapIndex("second");

    expect(sent.map((m) => (m as { rendered_map_index: string }).rendered_map_index)).toEqual([
      "first",
      "second",
    ]);
  });

  it("rejects an empty label without sending a request", async () => {
    const { client: c, sent } = recordingClient();
    await expect(c.setRenderedMapIndex("")).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });

  it.each([
    ["null", null],
    ["undefined", undefined],
    ["number", 3],
  ])("rejects a %s label without sending a request", async (_label, label) => {
    const { client: c, sent } = recordingClient();
    // @ts-expect-error exercising the runtime guard against an untyped caller.
    await expect(c.setRenderedMapIndex(label)).rejects.toThrow(TypeError);
    expect(sent).toHaveLength(0);
  });

  it("throws on an error reply", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } }]);
    await expect(c.setRenderedMapIndex("x")).rejects.toThrow(
      /SetRenderedMapIndex failed: API_SERVER_ERROR/,
    );
  });
});

describe("taskStateStore.get", () => {
  it("sends GetTaskStateStore with the bound ti_id and returns the stored value", async () => {
    const { client: c, sent } = recordingClient({ type: "TaskStateStoreResult", value: { n: 1 } });

    await expect(c.taskStateStore.get("k")).resolves.toEqual({ n: 1 });

    expect(sent[0]).toEqual({ type: "GetTaskStateStore", ti_id: FAKE_TI_ID, key: "k" });
  });

  it("returns null for the exact TASK_STORE_NOT_FOUND code", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "TASK_STORE_NOT_FOUND" } }]);
    expect(await c.taskStateStore.get("k")).toBeNull();
  });

  it("rejects for an API_SERVER_ERROR with status 404, which is not in its absence policy", async () => {
    const c = client([
      { body: null, error: { error: "API_SERVER_ERROR", detail: { status_code: 404 } } },
    ]);
    await expect(c.taskStateStore.get("k")).rejects.toThrow(/API_SERVER_ERROR/);
  });

  it("rejects for VARIABLE_NOT_FOUND, which is not in its absence policy", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "VARIABLE_NOT_FOUND" } }]);
    await expect(c.taskStateStore.get("k")).rejects.toThrow(/VARIABLE_NOT_FOUND/);
  });

  it("rejects on an empty key without sending a request", async () => {
    const { client: c, sent } = recordingClient();
    await expect(c.taskStateStore.get("")).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });
});

describe("assetStateStore", () => {
  const ORDERS = new Asset({ name: "orders", uri: "file:///orders" });
  const RAW = Asset.ref({ uri: "file:///raw" });
  const EXPORTS = new AssetAlias({ name: "daily_exports" });

  const BY_NAME: AssetStateTarget = { kind: "name", name: "orders" };
  const BY_URI: AssetStateTarget = { kind: "uri", uri: "file:///raw" };

  /** Resolves `ORDERS` by name and `RAW` by URI, as the task's assets do, and throws for any other. */
  function stateOf() {
    return {
      inletTarget: vi.fn(),
      stateStoreTarget: vi.fn((asset: AssetLike): AssetStateTarget => {
        if (asset === ORDERS) return BY_NAME;
        if (asset === RAW) return BY_URI;
        throw new Error("neither an inlet nor an outlet of this task");
      }),
    };
  }

  /** Answers each request with `reply`, and keeps the requests with the options they were sent with. */
  function asking(reply: { body: unknown; error?: unknown }) {
    const requests: { body: Record<string, unknown>; opts: unknown }[] = [];
    const comm = {
      request: async (body: Record<string, unknown>, opts?: unknown) => {
        requests.push({ body, opts });
        return reply;
      },
    } as unknown as CommChannel;
    const assets = stateOf();
    const client = createCoordinatorClient(comm, FAKE_CTX, FAKE_TI_ID, null, { assets });
    return { client, requests, assets };
  }

  const OK = { body: { type: "OKResponse", ok: true } };
  // The supervisor may run the state store backend in its sidecar, so the runtime waits for it.
  const SIDECAR_WAIT = { timeoutMs: 150_000 };

  it.each([
    ["an asset", ORDERS, { name: "orders" }, "ByName"],
    ["a reference by URI", RAW, { uri: "file:///raw" }, "ByUri"],
  ])("addresses %s as the task's assets say", async (_what, asset, address, suffix) => {
    const { client, requests, assets } = asking({
      body: { type: "AssetStateStoreResult", value: "w1" },
    });
    const store = client.assetStateStore(asset);
    expect(assets.stateStoreTarget).toHaveBeenCalledExactlyOnceWith(asset);

    await expect(store.get<string>("watermark")).resolves.toBe("w1");

    expect(requests).toEqual([
      {
        body: { type: `GetAssetStateStore${suffix}`, ...address, key: "watermark" },
        opts: SIDECAR_WAIT,
      },
    ]);
  });

  it.each([
    [
      "set",
      ORDERS,
      (store: ReturnType<TaskClient["assetStateStore"]>) => store.set("k", { n: 1 }),
      { type: "SetAssetStateStoreByName", name: "orders", key: "k", value: { n: 1 } },
    ],
    [
      "set by URI",
      RAW,
      (store: ReturnType<TaskClient["assetStateStore"]>) => store.set("k", "v"),
      { type: "SetAssetStateStoreByUri", uri: "file:///raw", key: "k", value: "v" },
    ],
    [
      "delete",
      ORDERS,
      (store: ReturnType<TaskClient["assetStateStore"]>) => store.delete("k"),
      { type: "DeleteAssetStateStoreByName", name: "orders", key: "k" },
    ],
    [
      "delete by URI",
      RAW,
      (store: ReturnType<TaskClient["assetStateStore"]>) => store.delete("k"),
      { type: "DeleteAssetStateStoreByUri", uri: "file:///raw", key: "k" },
    ],
    [
      "clear",
      ORDERS,
      (store: ReturnType<TaskClient["assetStateStore"]>) => store.clear(),
      { type: "ClearAssetStateStoreByName", name: "orders" },
    ],
    [
      "clear by URI",
      RAW,
      (store: ReturnType<TaskClient["assetStateStore"]>) => store.clear(),
      { type: "ClearAssetStateStoreByUri", uri: "file:///raw" },
    ],
  ])("sends %s and resolves on the OKResponse", async (_op, asset, call, body) => {
    const { client, requests } = asking(OK);

    await expect(call(client.assetStateStore(asset))).resolves.toBeUndefined();

    expect(requests).toEqual([{ body, opts: SIDECAR_WAIT }]);
  });

  it("returns null for the exact ASSET_STORE_NOT_FOUND code", async () => {
    const { client } = asking({ body: { type: "ErrorResponse", error: "ASSET_STORE_NOT_FOUND" } });

    expect(await client.assetStateStore(ORDERS).get("k")).toBeNull();
  });

  it("returns null for a stored null", async () => {
    const { client } = asking({ body: { type: "AssetStateStoreResult", value: null } });

    expect(await client.assetStateStore(ORDERS).get("k")).toBeNull();
  });

  it.each([
    ["TASK_STORE_NOT_FOUND", { body: { type: "ErrorResponse", error: "TASK_STORE_NOT_FOUND" } }],
    ["ASSET_NOT_FOUND", { body: { type: "ErrorResponse", error: "ASSET_NOT_FOUND" } }],
    [
      "API_SERVER_ERROR",
      { body: null, error: { error: "API_SERVER_ERROR", detail: { status_code: 404 } } },
    ],
  ])("rejects get for %s, which is not an absent key", async (code, reply) => {
    const { client } = asking(reply);

    await expect(client.assetStateStore(ORDERS).get("k")).rejects.toThrow(
      `GetAssetStateStoreByName failed: ${code}`,
    );
  });

  it.each([
    ["Set", (store: ReturnType<TaskClient["assetStateStore"]>) => store.set("k", 1)],
    ["Delete", (store: ReturnType<TaskClient["assetStateStore"]>) => store.delete("k")],
    ["Clear", (store: ReturnType<TaskClient["assetStateStore"]>) => store.clear()],
  ])("rejects %s on an error, an absent key included", async (verb, call) => {
    const { client } = asking({
      body: { type: "ErrorResponse", error: "ASSET_STORE_NOT_FOUND" },
    });

    await expect(call(client.assetStateStore(ORDERS))).rejects.toThrow(
      `${verb}AssetStateStoreByName failed: ASSET_STORE_NOT_FOUND`,
    );
  });

  it("rejects a reply of another type", async () => {
    const { client } = asking({ body: { type: "TaskStateStoreResult", value: 1 } });

    await expect(client.assetStateStore(ORDERS).get("k")).rejects.toThrow(
      'unexpected response type "TaskStateStoreResult"',
    );
  });

  it.each([
    ["null", null],
    ["undefined", undefined],
    ["NaN", Number.NaN],
    ["Infinity", Number.POSITIVE_INFINITY],
  ])("rejects set of %s without sending a request", async (_name, value) => {
    const { client, requests } = asking(OK);

    await expect(
      client.assetStateStore(ORDERS).set("k", value as unknown as string),
    ).rejects.toThrow("asset state store value must not be null, NaN, or Infinity");
    expect(requests).toEqual([]);
  });

  it.each([
    ["get", (store: ReturnType<TaskClient["assetStateStore"]>, key: string) => store.get(key)],
    ["set", (store: ReturnType<TaskClient["assetStateStore"]>, key: string) => store.set(key, 1)],
    [
      "delete",
      (store: ReturnType<TaskClient["assetStateStore"]>, key: string) => store.delete(key),
    ],
  ])("rejects %s of a key that is empty or not a string, without a request", async (_op, call) => {
    const { client, requests } = asking(OK);
    const store = client.assetStateStore(ORDERS);

    await expect(call(store, "")).rejects.toThrow(RangeError);
    await expect(call(store, 7 as unknown as string)).rejects.toThrow(TypeError);
    expect(requests).toEqual([]);
  });

  it("throws at once for an asset the task's assets reject, and sends nothing", () => {
    const { client, requests } = asking(OK);

    expect(() =>
      client.assetStateStore(new Asset({ name: "other", uri: "file:///other" })),
    ).toThrow("neither an inlet nor an outlet of this task");
    expect(() => client.assetStateStore(EXPORTS as unknown as Asset)).toThrow(
      "neither an inlet nor an outlet of this task",
    );
    expect(requests).toEqual([]);
  });

  it("throws when the client was given no task assets", () => {
    expect(() => client([]).assetStateStore(ORDERS)).toThrow(
      "No asset is an inlet or an outlet of this task",
    );
  });
});

describe("getVariable does not read TASK_STORE_NOT_FOUND as absence", () => {
  it("rejects for TASK_STORE_NOT_FOUND, which is not in its absence policy", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "TASK_STORE_NOT_FOUND" } }]);
    await expect(c.getVariable("k")).rejects.toThrow(/TASK_STORE_NOT_FOUND/);
  });
});

describe("taskStateStore.set retention", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("sends expires_at null for NEVER_EXPIRE", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await c.taskStateStore.set("k", 1, { retention: NEVER_EXPIRE });

    expect(sent[0]).toEqual({
      type: "SetTaskStateStore",
      ti_id: FAKE_TI_ID,
      key: "k",
      value: 1,
      expires_at: null,
    });
  });

  it("sends now + retention for a finite retention", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await c.taskStateStore.set("k", 1, { retention: 60 });

    expect(sent[0]).toMatchObject({ expires_at: "2026-01-01T00:01:00.000Z" });
  });

  it("sends now (expire immediately) for retention 0", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await c.taskStateStore.set("k", 1, { retention: 0 });

    expect(sent[0]).toMatchObject({ expires_at: "2026-01-01T00:00:00.000Z" });
  });

  it.each([
    ["0", "0", null],
    ["7", "7", "2026-01-08T00:00:00.000Z"],
    ["7.0", "7.0", "2026-01-08T00:00:00.000Z"],
  ])("resolves the default_retention_days env var: %s", async (_label, raw, expected) => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
    vi.stubEnv(RETENTION_ENV_VAR, raw);
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await c.taskStateStore.set("k", 1);

    expect(sent[0]).toMatchObject({ expires_at: expected });
  });

  it.each([
    ["-1", "-1"],
    ["abc", "abc"],
    ["fractional", "7.5"],
    ["empty", ""],
  ])("rejects an invalid default_retention_days env var: %s", async (_label, raw) => {
    vi.stubEnv(RETENTION_ENV_VAR, raw);
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await expect(c.taskStateStore.set("k", 1)).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });

  it("rejects when the coordinator did not pass default_retention_days", async () => {
    vi.stubEnv(RETENTION_ENV_VAR, undefined);
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await expect(c.taskStateStore.set("k", 1)).rejects.toThrow(RETENTION_ENV_VAR);
    expect(sent).toHaveLength(0);
  });
});

describe("taskStateStore.set guards", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it.each([
    ["null", null],
    ["undefined", undefined],
    ["NaN", Number.NaN],
    ["Infinity", Number.POSITIVE_INFINITY],
    ["-Infinity", Number.NEGATIVE_INFINITY],
  ])("rejects a %s value without sending a request", async (_label, value) => {
    const { client: c, sent } = recordingClient();
    // @ts-expect-error exercising the runtime guard against an untyped caller.
    await expect(c.taskStateStore.set("k", value)).rejects.toThrow(TypeError);
    expect(sent).toHaveLength(0);
  });

  it.each([
    ["negative", -1],
    ["NaN", Number.NaN],
  ])("rejects retention=%s without sending a request", async (_label, retention) => {
    const { client: c, sent } = recordingClient();
    await expect(c.taskStateStore.set("k", 1, { retention })).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });

  it("reports an overflowing retention in seconds", async () => {
    const { client: c, sent } = recordingClient();
    await expect(c.taskStateStore.set("k", 1, { retention: 1e12 })).rejects.toThrow(
      "a retention that ends 1000000000000s from now",
    );
    expect(sent).toHaveLength(0);
  });

  it("rejects an empty key without sending a request", async () => {
    const { client: c, sent } = recordingClient();
    await expect(c.taskStateStore.set("", 1, { retention: 60 })).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });
});

describe("taskStateStore.delete", () => {
  it("sends DeleteTaskStateStore and resolves on the supervisor's OKResponse", async () => {
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await expect(c.taskStateStore.delete("k")).resolves.toBeUndefined();

    expect(sent[0]).toEqual({ type: "DeleteTaskStateStore", ti_id: FAKE_TI_ID, key: "k" });
  });

  it("rejects on an empty key without sending a request", async () => {
    const { client: c, sent } = recordingClient();
    await expect(c.taskStateStore.delete("")).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });
});

describe("task state store key type guard", () => {
  it.each([
    [
      "get",
      (c: TaskClient) => {
        // @ts-expect-error exercising the runtime guard against an untyped caller.
        return c.taskStateStore.get(undefined);
      },
    ],
    [
      "set",
      (c: TaskClient) => {
        // @ts-expect-error exercising the runtime guard against an untyped caller.
        return c.taskStateStore.set(undefined, 1, { retention: 60 });
      },
    ],
    [
      "delete",
      (c: TaskClient) => {
        // @ts-expect-error exercising the runtime guard against an untyped caller.
        return c.taskStateStore.delete(undefined);
      },
    ],
  ])("%s rejects a non-string key without sending a request", async (_label, call) => {
    const { client: c, sent } = recordingClient();
    await expect(call(c)).rejects.toThrow(TypeError);
    expect(sent).toHaveLength(0);
  });
});

describe("taskStateStore.clear", () => {
  it("sends ClearTaskStateStore with no key and resolves on the supervisor's OKResponse", async () => {
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await expect(c.taskStateStore.clear()).resolves.toBeUndefined();

    expect(sent[0]).toEqual({ type: "ClearTaskStateStore", ti_id: FAKE_TI_ID });
  });
});

describe("resolveArgBindings", () => {
  const DAG = { dag_id: "d", tasks: [{ __type: "operator", __var: { task_id: "t" } }] };

  function askingClient(frame: { body: unknown; error?: unknown }) {
    const requests: { body: unknown; opts: unknown }[] = [];
    const comm = {
      request: async (body: unknown, opts?: unknown) => {
        requests.push({ body, opts });
        return frame;
      },
    } as unknown as CommChannel;
    return { client: createCoordinatorClient(comm, MAPPED_CTX, FAKE_TI_ID), requests };
  }

  it("sends the serialized Dag and waits longer than the sidecar may take", async () => {
    const { client, requests } = askingClient({
      body: { type: "ArgBindingsResult", bindings: [] },
    });

    await client.resolveArgBindings(DAG);

    expect(requests).toEqual([
      { body: { type: "ResolveArgBindings", dag: DAG }, opts: { timeoutMs: 150_000 } },
    ]);
  });

  it("answers the bindings the sidecar resolved", async () => {
    const bindings = [{ name: "row", kind: "literal", value: "a", apply_map: true }];
    const { client } = askingClient({ body: { type: "ArgBindingsResult", bindings } });

    expect(await client.resolveArgBindings(DAG)).toEqual({ type: "ArgBindingsResult", bindings });
  });

  it("answers how the sidecar says to end the task when it could not resolve them", async () => {
    const failed = { type: "ArgBindingsFailed", outcome: "skip", error: "c.csv is not wanted" };
    const { client } = askingClient({ body: failed });

    expect(await client.resolveArgBindings(DAG)).toEqual(failed);
  });

  it("throws on any other reply", async () => {
    const { client } = askingClient({ body: { type: "XComResult", key: "k", value: 1 } });

    await expect(client.resolveArgBindings(DAG)).rejects.toThrowError(
      'ResolveArgBindings: unexpected response type "XComResult"',
    );
  });

  it("throws on an error frame", async () => {
    const { client } = askingClient({
      body: { type: "ErrorResponse", error: "API_SERVER_ERROR", detail: { status_code: 404 } },
    });

    await expect(client.resolveArgBindings(DAG)).rejects.toThrowError(
      "ResolveArgBindings failed: API_SERVER_ERROR",
    );
  });
});

describe("renderTemplateFields", () => {
  function askingClient(frame: { body: unknown; error?: unknown }) {
    const requests: { body: unknown; opts: unknown }[] = [];
    const comm = {
      request: async (body: unknown, opts?: unknown) => {
        requests.push({ body, opts });
        return frame;
      },
    } as unknown as CommChannel;
    return { client: createCoordinatorClient(comm, FAKE_CTX, FAKE_TI_ID), requests };
  }

  it("sends the values and waits longer than the sidecar may take", async () => {
    const { client, requests } = askingClient({
      body: { type: "RenderedTemplateFieldsResult", values: { message: "run=r1" } },
    });

    await client.renderTemplateFields({ message: "run={{ run_id }}" });

    expect(requests).toEqual([
      {
        body: { type: "RenderTemplateFields", values: { message: "run={{ run_id }}" } },
        opts: { timeoutMs: 150_000 },
      },
    ]);
  });

  it("answers the rendered value of each name", async () => {
    const values = { message: "run=r1", items: ["a", { b: "2026-12-15" }] };
    const { client } = askingClient({ body: { type: "RenderedTemplateFieldsResult", values } });

    expect(await client.renderTemplateFields({ message: "", items: [] })).toEqual(values);
  });

  it("throws the message the supervisor gives for an error on the frame", async () => {
    const message =
      "Template field 'message' failed to render: UndefinedError: 'nope' is undefined";
    const { client } = askingClient({
      body: null,
      error: { error: "GENERIC_ERROR", detail: { status_code: null, message } },
    });

    await expect(client.renderTemplateFields({ message: "{{ nope.x }}" })).rejects.toThrowError(
      message,
    );
  });

  it("throws the message of an ErrorResponse body", async () => {
    const { client } = askingClient({
      body: { type: "ErrorResponse", error: "GENERIC_ERROR", detail: { message: "no sidecar" } },
    });

    await expect(client.renderTemplateFields({ message: "x" })).rejects.toThrowError("no sidecar");
  });

  it("names the error code when the supervisor gives no message", async () => {
    const { client } = askingClient({ body: null, error: { error: "API_SERVER_ERROR" } });

    await expect(client.renderTemplateFields({ message: "x" })).rejects.toThrowError(
      "RenderTemplateFields failed: API_SERVER_ERROR",
    );
  });

  it("throws on any other reply", async () => {
    const { client } = askingClient({ body: { type: "XComResult", key: "k", value: 1 } });

    await expect(client.renderTemplateFields({ message: "x" })).rejects.toThrowError(
      'RenderTemplateFields: unexpected response type "XComResult"',
    );
  });
});

describe("the asset requests", () => {
  function askingClient(frame: { body: unknown; error?: unknown }) {
    const requests: { body: unknown; opts: unknown }[] = [];
    const comm = {
      request: async (body: unknown, opts?: unknown) => {
        requests.push({ body, opts });
        return frame;
      },
    } as unknown as CommChannel;
    return { client: createCoordinatorClient(comm, FAKE_CTX, FAKE_TI_ID), requests };
  }

  describe("normalizeAssetUris", () => {
    it("sends the URIs and waits longer than the sidecar may take", async () => {
      const uris = { "FILE:///A/": "file:///A" };
      const { client, requests } = askingClient({ body: { type: "NormalizedAssetUris", uris } });

      expect(await client.normalizeAssetUris(["FILE:///A/"])).toEqual(uris);

      expect(requests).toEqual([
        {
          body: { type: "NormalizeAssetUris", uris: ["FILE:///A/"] },
          opts: { timeoutMs: 150_000 },
        },
      ]);
    });

    it("throws the message of the sidecar for an invalid URI", async () => {
      const message = "Invalid asset URI at position 0: ValueError: bad scheme";
      const { client } = askingClient({
        body: null,
        error: { error: "GENERIC_ERROR", detail: { status_code: null, message } },
      });

      await expect(client.normalizeAssetUris(["airflow://x"])).rejects.toThrowError(message);
    });

    it("names the error code when the supervisor gives no message", async () => {
      const { client } = askingClient({ body: null, error: { error: "API_SERVER_ERROR" } });

      await expect(client.normalizeAssetUris(["x"])).rejects.toThrowError(
        "NormalizeAssetUris failed: API_SERVER_ERROR",
      );
    });

    it("throws on any other reply", async () => {
      const { client } = askingClient({ body: { type: "OKResponse", ok: true } });

      await expect(client.normalizeAssetUris(["x"])).rejects.toThrowError(
        'NormalizeAssetUris: unexpected response type "OKResponse"',
      );
    });
  });

  describe.each([
    ["getAssetByName", "GetAssetByName", "orders", { name: "orders" }],
    ["getAssetByUri", "GetAssetByUri", "file:///orders", { uri: "file:///orders" }],
  ] as const)("%s", (method, type, argument, fields) => {
    const asset = {
      type: "AssetResult",
      name: "orders",
      uri: "file:///orders",
      group: "sales",
      extra: { owner: "ts" },
    };

    it("sends the lookup and answers the asset", async () => {
      const { client, requests } = askingClient({ body: asset });

      expect(await client[method](argument)).toEqual(asset);

      expect(requests[0]?.body).toEqual({ type, ...fields });
    });

    it.each([
      ["the supervisor's own code", { error: "ASSET_NOT_FOUND", detail: { name: "x" } }],
      [
        "a 404 of the API server",
        { error: "API_SERVER_ERROR", detail: { status_code: 404, message: "gone" } },
      ],
    ])("answers null for %s", async (_what, error) => {
      const { client } = askingClient({ body: null, error });

      expect(await client[method](argument)).toBeNull();
    });

    it("throws for any other error", async () => {
      const { client } = askingClient({
        body: null,
        error: { error: "API_SERVER_ERROR", detail: { status_code: 500 } },
      });

      await expect(client[method](argument)).rejects.toThrowError(
        `${type} failed: API_SERVER_ERROR`,
      );
    });
  });

  describe("validateInletsAndOutlets", () => {
    it("sends the task instance id and answers the inactive assets", async () => {
      const inactive = [{ name: "orders", uri: "file:///orders", type: "Asset" }];
      const { client, requests } = askingClient({
        body: { type: "InactiveAssetsResult", inactive_assets: inactive },
      });

      expect(await client.validateInletsAndOutlets()).toEqual(inactive);

      expect(requests[0]?.body).toEqual({ type: "ValidateInletsAndOutlets", ti_id: FAKE_TI_ID });
    });

    it("answers an empty list when the supervisor leaves the field out", async () => {
      const { client } = askingClient({ body: { type: "InactiveAssetsResult" } });

      expect(await client.validateInletsAndOutlets()).toEqual([]);
    });

    it("throws on an error", async () => {
      const { client } = askingClient({ body: null, error: { error: "API_SERVER_ERROR" } });

      await expect(client.validateInletsAndOutlets()).rejects.toThrowError(
        "ValidateInletsAndOutlets failed: API_SERVER_ERROR",
      );
    });
  });
});

describe("the asset event requests", () => {
  const WIRE_EVENT = {
    id: 7,
    timestamp: "2026-12-01T08:30:00Z",
    extra: { rows: 42 },
    asset: { name: "orders", uri: "file:///orders", group: "asset", extra: { owner: "ts" } },
    created_dagruns: [{ run_id: "r2", dag_id: "consumer" }],
    source_task_id: "produce",
    source_dag_id: "producer",
    source_run_id: "r1",
    source_map_index: -1,
    partition_key: "2026-12-01",
  };

  const ORDERS_KEY = { name: "orders", uri: "file:///orders" };

  function asking(
    frame: { body: unknown; error?: unknown },
    options: CoordinatorClientOptions = {},
  ) {
    const requests: Record<string, unknown>[] = [];
    const comm = {
      request: async (body: Record<string, unknown>) => {
        requests.push(body);
        return frame;
      },
    } as unknown as CommChannel;
    return { client: createCoordinatorClient(comm, FAKE_CTX, FAKE_TI_ID, null, options), requests };
  }

  describe("getAssetEventByAsset", () => {
    it("sends the asset and the filters, and maps the events", async () => {
      const { client, requests } = asking({
        body: { type: "AssetEventsResult", asset_events: [WIRE_EVENT] },
      });

      const events = await client.getAssetEventByAsset(ORDERS_KEY, {
        ascending: false,
        limit: 5,
        partition_key: "2026-12-01",
        extra: { rows: "42" },
      });

      expect(requests).toEqual([
        {
          type: "GetAssetEventByAsset",
          ...ORDERS_KEY,
          ascending: false,
          limit: 5,
          partition_key: "2026-12-01",
          extra: { rows: "42" },
        },
      ]);
      expect(events).toEqual([
        {
          id: 7,
          timestamp: new Date("2026-12-01T08:30:00Z"),
          extra: { rows: 42 },
          asset: { name: "orders", uri: "file:///orders", group: "asset", extra: { owner: "ts" } },
          sourceDagId: "producer",
          sourceTaskId: "produce",
          sourceRunId: "r1",
          sourceMapIndex: -1,
          partitionKey: "2026-12-01",
        },
      ]);
    });

    it("answers null for what the event leaves out", async () => {
      const { client } = asking({
        body: {
          type: "AssetEventsResult",
          asset_events: [
            {
              id: 8,
              timestamp: "2026-12-01T08:30:00Z",
              asset: { name: "orders", uri: "file:///orders", group: "asset" },
              created_dagruns: [],
            },
          ],
        },
      });

      expect(await client.getAssetEventByAsset(ORDERS_KEY, { ascending: true })).toEqual([
        {
          id: 8,
          timestamp: new Date("2026-12-01T08:30:00Z"),
          extra: null,
          asset: { name: "orders", uri: "file:///orders", group: "asset", extra: null },
          sourceDagId: null,
          sourceTaskId: null,
          sourceRunId: null,
          sourceMapIndex: null,
          partitionKey: null,
        },
      ]);
    });

    it("reads a timestamp the supervisor sends as a Date", async () => {
      const at = new Date("2026-12-01T08:30:00Z");
      const { client } = asking({
        body: { type: "AssetEventsResult", asset_events: [{ ...WIRE_EVENT, timestamp: at }] },
      });

      const [event] = await client.getAssetEventByAsset(ORDERS_KEY, { ascending: true });

      expect(event!.timestamp).toEqual(at);
    });

    it("throws for a timestamp it cannot read", async () => {
      const { client } = asking({
        body: {
          type: "AssetEventsResult",
          asset_events: [{ ...WIRE_EVENT, timestamp: "yesterday" }],
        },
      });

      await expect(client.getAssetEventByAsset(ORDERS_KEY, { ascending: true })).rejects.toThrow(
        "the timestamp of an asset event is not a date-time",
      );
    });

    it("throws on an error", async () => {
      const { client } = asking({ body: null, error: { error: "API_SERVER_ERROR" } });

      await expect(client.getAssetEventByAsset(ORDERS_KEY, { ascending: true })).rejects.toThrow(
        "GetAssetEventByAsset failed: API_SERVER_ERROR",
      );
    });

    it("throws on any other reply", async () => {
      const { client } = asking({ body: { type: "OKResponse", ok: true } });

      await expect(client.getAssetEventByAsset(ORDERS_KEY, { ascending: true })).rejects.toThrow(
        'GetAssetEventByAsset: unexpected response type "OKResponse"',
      );
    });
  });

  describe("getAssetEventByAssetAlias", () => {
    it("sends the alias name and the filters, and maps the events", async () => {
      const { client, requests } = asking({
        body: { type: "AssetEventsResult", asset_events: [WIRE_EVENT] },
      });

      const events = await client.getAssetEventByAssetAlias("daily_exports", {
        ascending: true,
        after: "2026-12-01T00:00:00Z",
      });

      expect(requests).toEqual([
        {
          type: "GetAssetEventByAssetAlias",
          alias_name: "daily_exports",
          ascending: true,
          after: "2026-12-01T00:00:00Z",
        },
      ]);
      expect(events.map((event) => event.id)).toEqual([7]);
    });
  });

  describe("inletEvents", () => {
    const reply = { body: { type: "AssetEventsResult", asset_events: [WIRE_EVENT] } };
    const ORDERS = new Asset({ name: "orders", uri: "file:///orders" });
    const EXPORTS = new AssetAlias({ name: "daily_exports" });

    /** Resolves each asset in `known` to its target, as the task's assets do, and throws for any other. */
    function inletsOf(...known: [AssetLike, InletTarget][]) {
      return {
        inletTarget: vi.fn((asset: AssetLike) => {
          const found = known.find(([candidate]) => candidate === asset);
          if (found === undefined) throw new Error("orders is not an inlet of this task");
          return found[1];
        }),
        stateStoreTarget: vi.fn((): AssetStateTarget => {
          throw new Error("stateStoreTarget is not under test here");
        }),
      };
    }

    it("queries an asset inlet by its name and URI", async () => {
      const assets = inletsOf([ORDERS, { kind: "asset", ...ORDERS_KEY }]);
      const { client, requests } = asking(reply, { assets });

      const recent = await client.inletEvents(ORDERS).query({ ascending: false, limit: 5 });

      expect(assets.inletTarget).toHaveBeenCalledExactlyOnceWith(ORDERS);
      expect(requests).toEqual([
        { type: "GetAssetEventByAsset", ...ORDERS_KEY, ascending: false, limit: 5 },
      ]);
      expect(recent.map((event) => event.id)).toEqual([7]);
    });

    it("queries an alias inlet by its name", async () => {
      const { client, requests } = asking(reply, {
        assets: inletsOf([EXPORTS, { kind: "alias", name: "daily_exports" }]),
      });

      await client.inletEvents(EXPORTS).last({ partitionKey: "2026-12-01" });

      expect(requests).toEqual([
        {
          type: "GetAssetEventByAssetAlias",
          alias_name: "daily_exports",
          ascending: false,
          limit: 1,
          partition_key: "2026-12-01",
        },
      ]);
    });

    it("throws at once for an asset that is not an inlet, and sends nothing", () => {
      const { client, requests } = asking(reply, { assets: inletsOf() });

      expect(() => client.inletEvents(ORDERS)).toThrow("orders is not an inlet of this task");
      expect(requests).toEqual([]);
    });

    it("throws when the client was given no task assets", () => {
      const { client } = asking(reply);

      expect(() => client.inletEvents(ORDERS)).toThrow("No asset is an inlet of this task");
    });
  });
});
