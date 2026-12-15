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

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type { TaskClient, TaskStateStore } from "../../src/sdk/client.js";
import type { JsonValue } from "../../src/sdk/client-types.js";
import {
  DURABLE_RECORD_KEY,
  recordPollFailure,
  recordPollOutcome,
  recordTry,
  type DurableDecision,
  type DurableStatus,
} from "../../src/sdk/resumable-record.js";
import { runInTaskScope, type TaskContext } from "../../src/sdk/task.js";

const T0 = "2026-12-01T09:30:15.123Z";

type Try = Record<string, JsonValue>;

interface FixtureTry {
  readonly try_number: number;
  readonly decision: DurableDecision;
  readonly external_id: JsonValue;
  readonly status: DurableStatus | null;
  readonly submitted_at: string | null;
  readonly saved_seconds: number | null;
  readonly previous_external_id?: JsonValue;
}

interface Fixture {
  readonly required_keys: string[];
  readonly optional_keys: string[];
  readonly tries: FixtureTry[];
}

function memoryStore(initial?: JsonValue) {
  let record: unknown = initial ?? null;
  const store = {
    get: vi.fn(async () => record),
    set: vi.fn(async (_key: string, value: unknown) => {
      record = value;
    }),
  };
  return {
    store: store as unknown as TaskStateStore,
    spies: store,
    tries: () => (record as { tries: Try[] }).tries,
    record: () => record,
  };
}

// Runs `fn` as try `tryNumber` of a task whose state store is `store`.
function inTry<T>(store: TaskStateStore, tryNumber: number, fn: () => Promise<T>): Promise<T> {
  return runInTaskScope(
    {
      ctx: { ti: { tryNumber } } as unknown as TaskContext,
      client: { taskStateStore: store } as unknown as TaskClient,
    },
    fn,
  );
}

function at(isoTime: string): void {
  vi.setSystemTime(new Date(isoTime));
}

let warn: ReturnType<typeof vi.spyOn>;

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["Date"] });
  at(T0);
  warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
});

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("recordTry", () => {
  it("writes the first try with every key, no status and no saved time", async () => {
    const m = memoryStore();

    await inTry(m.store, 1, () => recordTry(m.store, "submitted", "job-1"));

    expect(m.spies.get).toHaveBeenCalledWith(DURABLE_RECORD_KEY);
    expect(m.spies.set).toHaveBeenCalledWith(DURABLE_RECORD_KEY, expect.anything());
    expect(m.record()).toStrictEqual({
      tries: [
        {
          try_number: 1,
          decision: "submitted",
          external_id: "job-1",
          status: null,
          submitted_at: T0,
          saved_seconds: null,
        },
      ],
    });
  });

  it("replaces the entry of the same try and appends the entry of another try", async () => {
    const m = memoryStore();

    await inTry(m.store, 1, () => recordTry(m.store, "submitted", "job-1"));
    await inTry(m.store, 1, () =>
      recordTry(m.store, "resubmitted", "job-2", { previousExternalId: "job-1" }),
    );
    expect(m.tries().map((t) => [t.try_number, t.decision])).toEqual([[1, "resubmitted"]]);

    await inTry(m.store, 2, () =>
      recordTry(m.store, "reconnected", "job-2", { status: "running" }),
    );
    expect(m.tries().map((t) => [t.try_number, t.decision])).toEqual([
      [1, "resubmitted"],
      [2, "reconnected"],
    ]);
  });

  describe("on a reconnect that ends in success", () => {
    it("saves the time since the job was submitted, matching an object ID by value", async () => {
      const m = memoryStore();
      const id = { cluster: "c1", run: 7 };
      await inTry(m.store, 1, () => recordTry(m.store, "submitted", id));
      at("2026-12-01T09:50:15.123Z");

      await inTry(m.store, 2, () =>
        recordTry(m.store, "reconnected", { run: 7, cluster: "c1" }, { status: "success" }),
      );

      expect(m.tries()[1]).toMatchObject({
        decision: "reconnected",
        status: "success",
        submitted_at: T0,
        saved_seconds: 1200,
      });
    });

    it("has no submit time and no saved time when no earlier try submitted the job", async () => {
      const m = memoryStore();

      await inTry(m.store, 2, () =>
        recordTry(m.store, "reconnected", "job-1", { status: "success" }),
      );

      expect(m.tries()[0]).toMatchObject({ submitted_at: null, saved_seconds: null });
    });

    it("takes the submit time of the try that started this job, not of an earlier job", async () => {
      const m = memoryStore();
      await inTry(m.store, 1, () => recordTry(m.store, "submitted", "job-1"));
      at("2026-12-01T09:40:15.123Z");
      await inTry(m.store, 2, () =>
        recordTry(m.store, "resubmitted", "job-2", { previousExternalId: "job-1" }),
      );
      at("2026-12-01T09:50:15.123Z");

      await inTry(m.store, 3, () =>
        recordTry(m.store, "reconnected", "job-2", { status: "success" }),
      );

      expect(m.tries()[2]).toMatchObject({
        submitted_at: "2026-12-01T09:40:15.123Z",
        saved_seconds: 600,
      });
    });

    it("skips an earlier try of the job that has no submit time", async () => {
      const m = memoryStore();
      await inTry(m.store, 1, () => recordTry(m.store, "submitted", "job-1"));
      await inTry(m.store, 2, () =>
        recordTry(m.store, "reconnected", "job-9", { status: "failed" }),
      );
      m.tries().push({
        try_number: 3,
        decision: "reconnected",
        external_id: "job-1",
        status: "running",
        submitted_at: null,
        saved_seconds: null,
      });
      at("2026-12-01T09:31:15.123Z");

      await inTry(m.store, 4, () =>
        recordTry(m.store, "reconnected", "job-1", { status: "success" }),
      );

      expect(m.tries()[3]).toMatchObject({ submitted_at: T0, saved_seconds: 60 });
    });
  });

  it("has no saved time for a reconnect that is still running or for any other decision", async () => {
    const m = memoryStore();
    await inTry(m.store, 1, () => recordTry(m.store, "submitted", "job-1"));
    at("2026-12-01T09:50:15.123Z");

    await inTry(m.store, 2, () =>
      recordTry(m.store, "reconnected", "job-1", { status: "running" }),
    );
    await inTry(m.store, 3, () =>
      recordTry(m.store, "already_succeeded", "job-1", { status: "success" }),
    );
    await inTry(m.store, 4, () => recordTry(m.store, "resumed", "job-1", { status: "success" }));

    expect(
      m
        .tries()
        .slice(1)
        .map((t) => t.saved_seconds),
    ).toEqual([null, null, null]);
    expect(
      m
        .tries()
        .slice(1)
        .map((t) => t.submitted_at),
    ).toEqual([T0, T0, T0]);
  });

  it("writes previous_external_id only when there is one, and keeps an ID of zero", async () => {
    const m = memoryStore();

    await inTry(m.store, 1, () => recordTry(m.store, "submitted", "job-1"));
    await inTry(m.store, 2, () =>
      recordTry(m.store, "resubmitted", "job-2", { previousExternalId: "job-1" }),
    );
    await inTry(m.store, 3, () =>
      recordTry(m.store, "resumed", "job-3", { previousExternalId: 0 }),
    );
    await inTry(m.store, 4, () =>
      recordTry(m.store, "resumed", "job-3", { previousExternalId: null }),
    );
    await inTry(m.store, 5, () =>
      recordTry(m.store, "resumed", "job-3", { previousExternalId: undefined }),
    );

    expect(m.tries().map((t) => "previous_external_id" in t)).toEqual([
      false,
      true,
      true,
      false,
      false,
    ]);
    expect(m.tries().map((t) => t.previous_external_id)).toEqual([
      undefined,
      "job-1",
      0,
      undefined,
      undefined,
    ]);
  });

  it.each<[string, JsonValue]>([
    ["a string", "garbage"],
    ["an array", [1, 2]],
    ["an object without tries", { other: 1 }],
    ["a record whose tries is not a list", { tries: "x" }],
  ])("replaces a stored record that is %s with a fresh one", async (_label, stored) => {
    const m = memoryStore(stored);

    await inTry(m.store, 1, () => recordTry(m.store, "submitted", "job-1"));

    expect(m.tries()).toHaveLength(1);
    expect(m.tries()[0]).toMatchObject({ try_number: 1, decision: "submitted" });
    expect(warn).not.toHaveBeenCalled();
  });

  it("drops entries of a stored record that are not objects and keeps the others", async () => {
    const keep = {
      try_number: 1,
      decision: "submitted",
      external_id: "a",
      status: null,
      submitted_at: T0,
      saved_seconds: null,
    };
    const m = memoryStore({ tries: [null, "x", 3, [1], keep] });

    await inTry(m.store, 2, () => recordTry(m.store, "reconnected", "a", { status: "running" }));

    expect(m.tries()).toHaveLength(2);
    expect(m.tries()[0]).toStrictEqual(keep);
  });

  it("logs a warning and does not throw when the record cannot be written", async () => {
    const m = memoryStore();
    m.spies.set.mockRejectedValueOnce(new Error("store down"));

    await expect(
      inTry(m.store, 1, () => recordTry(m.store, "submitted", "job-1")),
    ).resolves.toBeUndefined();

    expect(warn).toHaveBeenCalledWith("Could not record durable execution history: store down");
  });

  it("logs a warning, writes nothing and does not throw when the record cannot be read", async () => {
    const m = memoryStore();
    m.spies.get.mockRejectedValueOnce(new Error("store down"));

    await expect(
      inTry(m.store, 1, () => recordTry(m.store, "submitted", "job-1")),
    ).resolves.toBeUndefined();

    expect(m.spies.set).not.toHaveBeenCalled();
    expect(warn).toHaveBeenCalledWith("Could not record durable execution history: store down");
  });

  it("logs a warning and does not throw when it runs outside a task", async () => {
    const m = memoryStore();

    await expect(recordTry(m.store, "submitted", "job-1")).resolves.toBeUndefined();

    expect(m.spies.set).not.toHaveBeenCalled();
    expect(warn).toHaveBeenCalledWith(
      expect.stringContaining("only available inside a task handler"),
    );
  });
});

function statusReader(statuses: Record<string, string>) {
  return {
    getJobStatus: vi.fn(async (id: NonNullable<JsonValue>) => {
      const status = statuses[String(id)];
      if (status === undefined) throw new Error(`no status for ${String(id)}`);
      return status;
    }),
    isJobActive: vi.fn((status: string) => status === "RUNNING"),
    isJobSucceeded: vi.fn((status: string) => status === "SUCCEEDED"),
  };
}

describe("recordPollOutcome", () => {
  it("records success when the job is no longer active", async () => {
    const m = memoryStore();
    const job = statusReader({ a: "SUCCEEDED", b: "STOPPED" });

    await inTry(m.store, 2, () => recordPollOutcome(m.store, job, "reconnected", "a"));
    await inTry(m.store, 3, () => recordPollOutcome(m.store, job, "reconnected", "b"));

    expect(m.tries().map((t) => [t.external_id, t.status])).toEqual([
      ["a", "success"],
      ["b", "success"],
    ]);
  });

  it("records nothing when the job is still active", async () => {
    const m = memoryStore();

    await inTry(m.store, 2, () =>
      recordPollOutcome(m.store, statusReader({ a: "RUNNING" }), "reconnected", "a"),
    );

    expect(m.spies.set).not.toHaveBeenCalled();
  });

  it("carries the ID of the job a resume replaced", async () => {
    const m = memoryStore();

    await inTry(m.store, 2, () =>
      recordPollOutcome(m.store, statusReader({ b: "SUCCEEDED" }), "resumed", "b", "a"),
    );

    expect(m.tries()[0]).toMatchObject({
      decision: "resumed",
      external_id: "b",
      previous_external_id: "a",
    });
  });

  it("logs a warning and records nothing when the status cannot be read", async () => {
    const m = memoryStore();

    await expect(
      inTry(m.store, 2, () => recordPollOutcome(m.store, statusReader({}), "reconnected", "a")),
    ).resolves.toBeUndefined();

    expect(m.spies.set).not.toHaveBeenCalled();
    expect(warn).toHaveBeenCalledWith(
      "Could not read job status for durable execution history: no status for a",
    );
  });

  it("logs a warning when the job's own status check throws", async () => {
    const m = memoryStore();
    const job = statusReader({ a: "SUCCEEDED" });
    job.isJobActive.mockImplementation(() => {
      throw new Error("bad status");
    });

    await expect(
      inTry(m.store, 2, () => recordPollOutcome(m.store, job, "reconnected", "a")),
    ).resolves.toBeUndefined();

    expect(m.spies.set).not.toHaveBeenCalled();
    expect(warn).toHaveBeenCalledWith(expect.stringContaining("bad status"));
  });
});

describe("recordPollFailure", () => {
  it("records failed when the job ended without success", async () => {
    const m = memoryStore();

    await inTry(m.store, 2, () =>
      recordPollFailure(m.store, statusReader({ a: "FAILED" }), "reconnected", "a"),
    );

    expect(m.tries()[0]).toMatchObject({ decision: "reconnected", status: "failed" });
  });

  it.each(["RUNNING", "SUCCEEDED"])("records nothing when the job reports %s", async (reported) => {
    const m = memoryStore();

    await inTry(m.store, 2, () =>
      recordPollFailure(m.store, statusReader({ a: reported }), "reconnected", "a"),
    );

    expect(m.spies.set).not.toHaveBeenCalled();
  });

  it("carries the ID of the job a resume replaced", async () => {
    const m = memoryStore();

    await inTry(m.store, 2, () =>
      recordPollFailure(m.store, statusReader({ b: "FAILED" }), "resumed", "b", "a"),
    );

    expect(m.tries()[0]).toMatchObject({
      decision: "resumed",
      status: "failed",
      previous_external_id: "a",
    });
  });

  it("logs a warning and records nothing when the status cannot be read", async () => {
    const m = memoryStore();

    await expect(
      inTry(m.store, 2, () => recordPollFailure(m.store, statusReader({}), "reconnected", "a")),
    ).resolves.toBeUndefined();

    expect(m.spies.set).not.toHaveBeenCalled();
    expect(warn).toHaveBeenCalledWith(
      "Could not read job status for durable execution history: no status for a",
    );
  });
});

// The Python half of this contract is LANG_SDK_TRIES in
// airflow-core/tests/unit/api_fastapi/core_api/routes/ui/test_durable_execution.py. The fixture
// holds the same tries, so a key the UI reads cannot be dropped on one side only.
describe("the durable record contract", () => {
  const fixture = JSON.parse(
    readFileSync(
      fileURLToPath(new URL("../fixtures/durable-record.json", import.meta.url)),
      "utf8",
    ),
  ) as Fixture;

  it.each(fixture.tries.map((entry, index) => [`${index + 1}: ${entry.decision}`, entry] as const))(
    "writes the same keys as the fixture try %s",
    async (_label, expected) => {
      const m = memoryStore();

      await inTry(m.store, expected.try_number, () =>
        recordTry(m.store, expected.decision, expected.external_id, {
          ...(expected.status === null ? {} : { status: expected.status }),
          previousExternalId: expected.previous_external_id,
        }),
      );

      const written = m.tries()[0] ?? {};
      expect(Object.keys(written).sort()).toEqual(Object.keys(expected).sort());
      expect(written.decision).toBe(expected.decision);
      expect(written.status).toBe(expected.status);
    },
  );

  it("lists the keys of every fixture try and no other", () => {
    for (const entry of fixture.tries) {
      const keys = Object.keys(entry);
      expect(keys).toEqual(expect.arrayContaining(fixture.required_keys));
      expect(keys.filter((key) => !fixture.required_keys.includes(key))).toSatisfy(
        (extra: string[]) => extra.every((key) => fixture.optional_keys.includes(key)),
      );
    }
  });

  it("writes the timestamps in the format the fixture uses", async () => {
    const m = memoryStore();
    await inTry(m.store, 1, () => recordTry(m.store, "submitted", "job-1"));

    const isoMillis = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;
    expect(m.tries()[0]?.submitted_at).toMatch(isoMillis);
    for (const entry of fixture.tries) {
      if (entry.submitted_at !== null) expect(entry.submitted_at).toMatch(isoMillis);
    }
  });
});
