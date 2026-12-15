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

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type { TaskClient, TaskStateStore } from "../../src/sdk/client.js";
import type { JsonValue } from "../../src/sdk/client-types.js";
import { executeResumable, type ResumableJob } from "../../src/sdk/resumable.js";
import { DURABLE_RECORD_KEY } from "../../src/sdk/resumable-record.js";
import { runInTaskScope, type TaskContext } from "../../src/sdk/task.js";

const RESERVED_KEY = DURABLE_RECORD_KEY;

interface Harness {
  readonly calls: string[];
  readonly data: Map<string, JsonValue>;
  readonly run: <T>(fn: () => Promise<T>) => Promise<T>;
  readonly store: TaskStateStore;
}

// Every store call and job call lands in `calls`, so a test reads the order of events off one list.
// Reads of the durable record are left out, and a write of it shows as `durable:<decision>:<status>`.
function harness(initial: Record<string, JsonValue> = {}, tryNumber = 1): Harness {
  const calls: string[] = [];
  const data = new Map<string, JsonValue>(Object.entries(initial));
  const store = {
    get: async (key: string) => {
      if (key !== RESERVED_KEY) calls.push(`get:${key}`);
      return data.get(key) ?? null;
    },
    set: async (key: string, value: JsonValue) => {
      if (key === RESERVED_KEY) {
        const { tries } = value as { tries: { decision: string; status: string | null }[] };
        const last = tries[tries.length - 1];
        calls.push(`durable:${last?.decision}:${last?.status ?? "-"}`);
      } else {
        calls.push(`set:${key}=${JSON.stringify(value)}`);
      }
      data.set(key, value);
    },
    delete: async (key: string) => {
      calls.push(`delete:${key}`);
      data.delete(key);
    },
    clear: async () => {
      calls.push("clear");
      data.clear();
    },
  } as unknown as TaskStateStore;
  const scope = {
    ctx: { ti: { tryNumber }, signal: new AbortController().signal } as unknown as TaskContext,
    client: { taskStateStore: store } as unknown as TaskClient,
  };
  return { calls, data, store, run: (fn) => runInTaskScope(scope, fn) };
}

interface JobOptions {
  readonly ids?: JsonValue[];
  readonly status?: string;
  /** What the job reports once `pollUntilComplete` has returned. */
  readonly statusAfterPoll?: string;
  readonly result?: unknown;
}

function makeJob(
  calls: string[],
  {
    ids = ["job-1"],
    status = "RUNNING",
    statusAfterPoll = "SUCCEEDED",
    result = "done",
  }: JobOptions = {},
) {
  const queue = [...ids];
  let current = status;
  const job = {
    submitJob: vi.fn(async () => {
      calls.push("submit");
      return queue.shift() as NonNullable<JsonValue>;
    }),
    getJobStatus: vi.fn(async (id: NonNullable<JsonValue>) => {
      calls.push(`status:${JSON.stringify(id)}`);
      return current;
    }),
    isJobActive: vi.fn((s: string) => s === "RUNNING"),
    isJobSucceeded: vi.fn((s: string) => s === "SUCCEEDED"),
    pollUntilComplete: vi.fn(async (id: NonNullable<JsonValue>) => {
      calls.push(`poll:${JSON.stringify(id)}`);
      current = statusAfterPoll;
    }),
    getJobResult: vi.fn(async (id: NonNullable<JsonValue>) => {
      calls.push(`result:${JSON.stringify(id)}`);
      return result;
    }),
  };
  return job satisfies ResumableJob<NonNullable<JsonValue>, unknown>;
}

let info: ReturnType<typeof vi.spyOn>;

beforeEach(() => {
  info = vi.spyOn(console, "info").mockImplementation(() => undefined);
});

afterEach(() => {
  vi.restoreAllMocks();
});

describe("executeResumable on a first try", () => {
  it("submits, stores the ID, polls and returns the result, in that order", async () => {
    const h = harness();
    const job = makeJob(h.calls);

    const result = await h.run(() => executeResumable(job));

    expect(result).toBe("done");
    expect(h.calls).toEqual([
      "get:remote_job_id",
      "submit",
      'set:remote_job_id="job-1"',
      "durable:submitted:-",
      'poll:"job-1"',
      'result:"job-1"',
    ]);
    expect(job.getJobStatus).not.toHaveBeenCalled();
  });

  it("writes and reads the key named by externalIdKey", async () => {
    const h = harness({ remote_job_id: "other" });
    const job = makeJob(h.calls);

    await h.run(() => executeResumable(job, { externalIdKey: "glue_job_run_id" }));

    expect(h.calls.slice(0, 3)).toEqual([
      "get:glue_job_run_id",
      "submit",
      'set:glue_job_run_id="job-1"',
    ]);
    expect(h.data.get("remote_job_id")).toBe("other");
  });

  it("keeps the stored ID when polling fails, so the retry can reconnect", async () => {
    const h = harness();
    const job = makeJob(h.calls);
    job.pollUntilComplete.mockRejectedValueOnce(new Error("worker lost"));

    await expect(h.run(() => executeResumable(job))).rejects.toThrow("worker lost");

    expect(h.data.get("remote_job_id")).toBe("job-1");
    expect(job.getJobResult).not.toHaveBeenCalled();
  });

  it("rejects a job ID that is null or undefined and stores nothing", async () => {
    for (const bad of [null, undefined]) {
      const h = harness();
      const job = makeJob(h.calls, { ids: [bad as unknown as JsonValue] });

      await expect(h.run(() => executeResumable(job))).rejects.toThrow(
        new TypeError(`submitJob must return a job ID, got ${String(bad)}`),
      );

      expect(h.calls.some((call) => call.startsWith("set:"))).toBe(false);
      expect(job.pollUntilComplete).not.toHaveBeenCalled();
    }
  });

  it("fails when the store cannot keep the ID, after the job was submitted", async () => {
    const h = harness();
    const job = makeJob(h.calls);
    vi.spyOn(h.store, "set").mockRejectedValueOnce(new Error("store down"));

    await expect(h.run(() => executeResumable(job))).rejects.toThrow("store down");

    expect(job.submitJob).toHaveBeenCalledOnce();
    expect(job.pollUntilComplete).not.toHaveBeenCalled();
  });
});

describe("executeResumable on a retry", () => {
  it("reconnects to an active job: no submit, poll the stored ID, return the result", async () => {
    const h = harness({ remote_job_id: "job-1" });
    const job = makeJob(h.calls, { status: "RUNNING" });

    const result = await h.run(() => executeResumable(job));

    expect(result).toBe("done");
    expect(h.calls).toEqual([
      "get:remote_job_id",
      'status:"job-1"',
      "durable:reconnected:running",
      'poll:"job-1"',
      'status:"job-1"',
      "durable:reconnected:success",
      'result:"job-1"',
    ]);
    expect(job.submitJob).not.toHaveBeenCalled();
    expect(info).toHaveBeenCalledWith(
      'Reconnecting to existing job externalIdKey=remote_job_id externalId="job-1" status=RUNNING',
    );
  });

  it("takes the result of a succeeded job without polling or submitting", async () => {
    const h = harness({ remote_job_id: "job-1" });
    const job = makeJob(h.calls, { status: "SUCCEEDED" });

    const result = await h.run(() => executeResumable(job));

    expect(result).toBe("done");
    expect(h.calls).toEqual([
      "get:remote_job_id",
      'status:"job-1"',
      "durable:already_succeeded:success",
      'result:"job-1"',
    ]);
    expect(job.pollUntilComplete).not.toHaveBeenCalled();
    expect(job.submitJob).not.toHaveBeenCalled();
    expect(info).toHaveBeenCalledWith(
      'Job already completed successfully, skipping resubmission externalIdKey=remote_job_id externalId="job-1"',
    );
  });

  it("asks whether the job is active before whether it succeeded", async () => {
    const h = harness({ remote_job_id: "job-1" });
    const job = makeJob(h.calls, { status: "BOTH" });
    job.isJobActive.mockReturnValue(true);
    job.isJobSucceeded.mockReturnValue(true);

    await h.run(() => executeResumable(job));

    expect(job.pollUntilComplete).toHaveBeenCalledWith("job-1");
    expect(job.isJobSucceeded).not.toHaveBeenCalled();
  });

  it("submits a new job when the stored one failed, and stores the new ID", async () => {
    const h = harness({ remote_job_id: "job-1" });
    const job = makeJob(h.calls, { ids: ["job-2"], status: "FAILED" });

    const result = await h.run(() => executeResumable(job));

    expect(result).toBe("done");
    expect(h.calls).toEqual([
      "get:remote_job_id",
      'status:"job-1"',
      "submit",
      'set:remote_job_id="job-2"',
      "durable:resubmitted:-",
      'poll:"job-2"',
      'result:"job-2"',
    ]);
    expect(h.data.get("remote_job_id")).toBe("job-2");
    expect(info).toHaveBeenCalledWith(
      'Prior job in terminal state, resubmitting fresh externalIdKey=remote_job_id externalId="job-1" status=FAILED',
    );
  });

  it("treats a status the job does not recognise like a failed one", async () => {
    const h = harness({ remote_job_id: "job-1" });
    const job = makeJob(h.calls, { ids: ["job-2"], status: "???" });

    await h.run(() => executeResumable(job));

    expect(job.submitJob).toHaveBeenCalledOnce();
  });

  it("is not changed by resumeOnRetry: false when the job cannot resume itself", async () => {
    const h = harness({ remote_job_id: "job-1" });
    const job = makeJob(h.calls, { ids: ["job-2"], status: "FAILED" });

    await h.run(() => executeResumable(job, { resumeOnRetry: false }));

    expect(h.data.get("remote_job_id")).toBe("job-2");
  });

  it.each<[string, JsonValue]>([
    ["zero", 0],
    ["an empty string", ""],
    ["an object", { cluster: "c1", run: 7 }],
    ["false", false],
  ])("reconnects to a stored ID that is %s, not treats it as absent", async (_label, stored) => {
    const h = harness({ remote_job_id: stored });
    const job = makeJob(h.calls, { status: "RUNNING" });

    await h.run(() => executeResumable(job));

    expect(job.submitJob).not.toHaveBeenCalled();
    expect(job.getJobStatus).toHaveBeenCalledWith(stored);
    expect(job.pollUntilComplete).toHaveBeenCalledWith(stored);
    expect(job.getJobResult).toHaveBeenCalledWith(stored);
  });

  it("fails the try without a submit when the status cannot be read", async () => {
    const h = harness({ remote_job_id: "job-1" });
    const job = makeJob(h.calls);
    job.getJobStatus.mockRejectedValueOnce(new Error("status unavailable"));

    await expect(h.run(() => executeResumable(job))).rejects.toThrow("status unavailable");

    expect(job.submitJob).not.toHaveBeenCalled();
    expect(h.data.get("remote_job_id")).toBe("job-1");
  });

  it("fails the try when the reconnected job fails, leaving the ID in place", async () => {
    const h = harness({ remote_job_id: "job-1" });
    const job = makeJob(h.calls, { status: "RUNNING" });
    job.pollUntilComplete.mockRejectedValueOnce(new Error("job failed"));

    await expect(h.run(() => executeResumable(job))).rejects.toThrow("job failed");

    expect(h.data.get("remote_job_id")).toBe("job-1");
  });
});

describe("executeResumable durable record", () => {
  const NOW = "2026-12-01T09:30:15.123Z";

  type Try = Record<string, JsonValue>;

  const submittedTry = (overrides: Try = {}): Try => ({
    try_number: 1,
    decision: "submitted",
    external_id: "job-1",
    status: null,
    submitted_at: "2026-12-01T09:10:15.123Z",
    saved_seconds: null,
    ...overrides,
  });

  const tryRecords = (h: Harness): Try[] => (h.data.get(RESERVED_KEY) as { tries: Try[] }).tries;

  let warn: ReturnType<typeof vi.spyOn>;

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(new Date(NOW));
    warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("records a first try as submitted, with every key the log page reads", async () => {
    const h = harness();

    await h.run(() => executeResumable(makeJob(h.calls)));

    expect(h.data.get(RESERVED_KEY)).toStrictEqual({
      tries: [
        {
          try_number: 1,
          decision: "submitted",
          external_id: "job-1",
          status: null,
          submitted_at: NOW,
          saved_seconds: null,
        },
      ],
    });
  });

  it("records a new job as resubmitted, with the ID of the job it replaced", async () => {
    const h = harness({ remote_job_id: "job-1", [RESERVED_KEY]: { tries: [submittedTry()] } }, 2);
    const job = makeJob(h.calls, { ids: ["job-2"], status: "FAILED" });

    await h.run(() => executeResumable(job));

    expect(tryRecords(h)).toStrictEqual([
      submittedTry(),
      {
        try_number: 2,
        decision: "resubmitted",
        external_id: "job-2",
        status: null,
        submitted_at: NOW,
        saved_seconds: null,
        previous_external_id: "job-1",
      },
    ]);
  });

  it("keeps a replaced job ID of zero", async () => {
    const h = harness({ remote_job_id: 0 }, 2);
    const job = makeJob(h.calls, { ids: [7], status: "FAILED" });

    await h.run(() => executeResumable(job));

    expect(tryRecords(h)[0]).toMatchObject({
      decision: "resubmitted",
      external_id: 7,
      previous_external_id: 0,
    });
  });

  it("records a reconnect as running, then as success with the run time it saved", async () => {
    const h = harness({ remote_job_id: "job-1", [RESERVED_KEY]: { tries: [submittedTry()] } }, 2);
    const job = makeJob(h.calls, { status: "RUNNING" });

    await h.run(() => executeResumable(job));

    expect(h.calls.filter((call) => call.startsWith("durable:"))).toEqual([
      "durable:reconnected:running",
      "durable:reconnected:success",
    ]);
    expect(tryRecords(h)).toStrictEqual([
      submittedTry(),
      {
        try_number: 2,
        decision: "reconnected",
        external_id: "job-1",
        status: "success",
        submitted_at: "2026-12-01T09:10:15.123Z",
        saved_seconds: 1200,
      },
    ]);
  });

  it("leaves a reconnect as running when the job is still active after the poll returns", async () => {
    const h = harness({ remote_job_id: "job-1" }, 2);
    const job = makeJob(h.calls, { status: "RUNNING", statusAfterPoll: "RUNNING" });

    await h.run(() => executeResumable(job));

    expect(tryRecords(h)).toHaveLength(1);
    expect(tryRecords(h)[0]).toMatchObject({
      decision: "reconnected",
      status: "running",
      saved_seconds: null,
    });
  });

  it("records a reconnect as failed when its poll throws and the job ended", async () => {
    const h = harness({ remote_job_id: "job-1" }, 2);
    const job = makeJob(h.calls);
    job.getJobStatus.mockResolvedValueOnce("RUNNING").mockResolvedValue("FAILED");
    job.pollUntilComplete.mockRejectedValueOnce(new Error("job failed"));

    await expect(h.run(() => executeResumable(job))).rejects.toThrow("job failed");

    expect(tryRecords(h)[0]).toMatchObject({ decision: "reconnected", status: "failed" });
    expect(job.getJobResult).not.toHaveBeenCalled();
  });

  it.each(["RUNNING", "SUCCEEDED"])(
    "keeps a reconnect as running when its poll throws while the job reports %s",
    async (reported) => {
      const h = harness({ remote_job_id: "job-1" }, 2);
      const job = makeJob(h.calls);
      job.getJobStatus.mockResolvedValueOnce("RUNNING").mockResolvedValue(reported);
      job.pollUntilComplete.mockRejectedValueOnce(new Error("wait timed out"));

      await expect(h.run(() => executeResumable(job))).rejects.toThrow("wait timed out");

      expect(tryRecords(h)[0]).toMatchObject({ decision: "reconnected", status: "running" });
    },
  );

  it("records a finished job as already succeeded, with the submit time of its first try", async () => {
    const h = harness({ remote_job_id: "job-1", [RESERVED_KEY]: { tries: [submittedTry()] } }, 2);
    const job = makeJob(h.calls, { status: "SUCCEEDED" });

    await h.run(() => executeResumable(job));

    expect(tryRecords(h)[1]).toStrictEqual({
      try_number: 2,
      decision: "already_succeeded",
      external_id: "job-1",
      status: "success",
      submitted_at: "2026-12-01T09:10:15.123Z",
      saved_seconds: null,
    });
    expect(job.pollUntilComplete).not.toHaveBeenCalled();
  });

  it("fails with the poll's error, not the status error, when the status cannot be read", async () => {
    const h = harness({ remote_job_id: "job-1" }, 2);
    const job = makeJob(h.calls);
    job.getJobStatus.mockResolvedValueOnce("RUNNING").mockRejectedValue(new Error("status down"));
    job.pollUntilComplete.mockRejectedValueOnce(new Error("job failed"));

    await expect(h.run(() => executeResumable(job))).rejects.toThrow("job failed");

    expect(tryRecords(h)[0]).toMatchObject({ status: "running" });
    expect(warn).toHaveBeenCalledWith(expect.stringContaining("status down"));
  });

  it("returns the result when the status cannot be read after the poll", async () => {
    const h = harness({ remote_job_id: "job-1" }, 2);
    const job = makeJob(h.calls);
    job.getJobStatus.mockResolvedValueOnce("RUNNING").mockRejectedValue(new Error("status down"));

    await expect(h.run(() => executeResumable(job))).resolves.toBe("done");

    expect(tryRecords(h)[0]).toMatchObject({ status: "running" });
    expect(warn).toHaveBeenCalledWith(expect.stringContaining("status down"));
  });

  it("returns the result when the record cannot be written", async () => {
    const h = harness();
    const job = makeJob(h.calls);
    const set = h.store.set.bind(h.store);
    vi.spyOn(h.store, "set").mockImplementation(async (key, value) => {
      if (key === RESERVED_KEY) throw new Error("store full");
      return set(key, value);
    });

    await expect(h.run(() => executeResumable(job))).resolves.toBe("done");

    expect(h.data.get("remote_job_id")).toBe("job-1");
    expect(warn).toHaveBeenCalledWith("Could not record durable execution history: store full");
  });

  it("writes one entry per try across the retries of a task", async () => {
    const first = harness();
    const failing = makeJob(first.calls);
    failing.pollUntilComplete.mockRejectedValueOnce(new Error("worker lost"));
    await expect(first.run(() => executeResumable(failing))).rejects.toThrow("worker lost");
    vi.setSystemTime(new Date("2026-12-01T09:40:15.123Z"));

    const second = harness(Object.fromEntries(first.data), 2);
    await second.run(() => executeResumable(makeJob(second.calls, { status: "RUNNING" })));

    expect(tryRecords(second)).toStrictEqual([
      submittedTry({ submitted_at: NOW }),
      {
        try_number: 2,
        decision: "reconnected",
        external_id: "job-1",
        status: "success",
        submitted_at: NOW,
        saved_seconds: 600,
      },
    ]);
  });
});

describe("executeResumable with durable: false", () => {
  it("submits, polls and returns the result without touching the store", async () => {
    const calls: string[] = [];
    const job = makeJob(calls, { ids: ["job-1"], status: "SUCCEEDED" });
    const untouched = new Proxy(
      {},
      {
        get: () => {
          throw new Error("the task state store must not be used");
        },
      },
    );
    const scope = {
      ctx: { signal: new AbortController().signal } as unknown as TaskContext,
      client: { taskStateStore: untouched } as unknown as TaskClient,
    };

    const result = await runInTaskScope(scope, () => executeResumable(job, { durable: false }));

    expect(result).toBe("done");
    expect(calls).toEqual(["submit", 'poll:"job-1"', 'result:"job-1"']);
    expect(job.getJobStatus).not.toHaveBeenCalled();
  });

  it("runs outside a task, because it needs no store", async () => {
    const calls: string[] = [];
    const job = makeJob(calls);

    await expect(executeResumable(job, { durable: false })).resolves.toBe("done");

    expect(calls).toEqual(["submit", 'poll:"job-1"', 'result:"job-1"']);
  });

  it("rejects a job ID that is null", async () => {
    const job = makeJob([], { ids: [null] });

    await expect(executeResumable(job, { durable: false })).rejects.toThrow(TypeError);
    expect(job.pollUntilComplete).not.toHaveBeenCalled();
  });
});

describe("executeResumable arguments", () => {
  it.each<
    [string, Parameters<typeof executeResumable>[1], new (...args: never[]) => Error, RegExp]
  >([
    ["an empty key", { externalIdKey: "" }, RangeError, /must not be empty/],
    ["the reserved key", { externalIdKey: RESERVED_KEY }, RangeError, /reserved/],
    [
      "a key that is not a string",
      { externalIdKey: 1 as unknown as string },
      TypeError,
      /must be a string/,
    ],
    [
      "durable that is not a boolean",
      { durable: "yes" as unknown as boolean },
      TypeError,
      /durable must be a boolean/,
    ],
    [
      "resumeOnRetry that is not a boolean",
      { resumeOnRetry: 1 as unknown as boolean },
      TypeError,
      /resumeOnRetry must be a boolean/,
    ],
  ])("rejects %s before any call", async (_label, options, errorClass, message) => {
    const h = harness();
    const job = makeJob(h.calls);

    const failure = h.run(() => executeResumable(job, options));

    await expect(failure).rejects.toBeInstanceOf(errorClass);
    await expect(failure).rejects.toThrow(message);
    expect(h.calls).toEqual([]);
  });

  it("rejects an invalid option even when durable is false", async () => {
    const job = makeJob([]);

    await expect(executeResumable(job, { durable: false, externalIdKey: "" })).rejects.toThrow(
      RangeError,
    );
    expect(job.submitJob).not.toHaveBeenCalled();
  });

  it("fails outside a task handler when the job is durable", async () => {
    const job = makeJob([]);

    await expect(executeResumable(job)).rejects.toThrow(
      /getClient\(\) is only available inside a task handler/,
    );
    expect(job.submitJob).not.toHaveBeenCalled();
  });
});
