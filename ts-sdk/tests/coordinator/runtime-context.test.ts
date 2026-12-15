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

import { buildContext } from "../../src/coordinator/runtime.js";
import type { LogChannel } from "../../src/coordinator/log-channel.js";
import type { StartupDetails } from "../../src/coordinator/protocol.js";

function makeDetails(
  overrides: {
    ti?: Record<string, unknown>;
    startDate?: string;
    maxTries?: number;
    dagRun?: Record<string, unknown>;
    params?: Record<string, unknown> | null;
    expandedTiCount?: number;
    taskRescheduleCount?: number;
  } = {},
): StartupDetails {
  return {
    type: "StartupDetails",
    ti: {
      id: "ti-1",
      task_id: "show",
      dag_id: "ctx_dag",
      run_id: "manual__1",
      try_number: 2,
      map_index: -1,
      ...overrides.ti,
    },
    start_date: overrides.startDate ?? "2026-03-04T05:06:07Z",
    ti_context: {
      max_tries: overrides.maxTries ?? 3,
      ...(overrides.params !== undefined && { params: overrides.params }),
      ...(overrides.expandedTiCount !== undefined && {
        expanded_ti_count: overrides.expandedTiCount,
      }),
      ...(overrides.taskRescheduleCount !== undefined && {
        task_reschedule_count: overrides.taskRescheduleCount,
      }),
      dag_run: {
        dag_id: "ctx_dag",
        run_id: "manual__1",
        run_after: "2026-03-04T00:00:00Z",
        run_type: "manual",
        logical_date: null,
        data_interval_start: null,
        data_interval_end: null,
        start_date: null,
        partition_key: null,
        ...overrides.dagRun,
      },
    },
  } as unknown as StartupDetails;
}

function makeLogs() {
  const warning = vi.fn();
  return { logs: { warning } as unknown as LogChannel, warning };
}

const SIGNAL = new AbortController().signal;

describe("buildContext", () => {
  it("maps the task instance and Dag run fields", () => {
    const { logs } = makeLogs();
    const ctx = buildContext(
      makeDetails({
        dagRun: {
          start_date: "2026-03-04T05:00:00Z",
          clear_number: 2,
          partition_key: "eu",
          partition_date: "2026-03-01T00:00:00Z",
          triggering_user_name: "jason",
          note: "backfilled by hand",
        },
      }),
      SIGNAL,
      logs,
    );

    expect(ctx.ti).toMatchObject({
      taskId: "show",
      mapIndex: -1,
      tryNumber: 2,
      maxTries: 3,
      startDate: new Date("2026-03-04T05:06:07Z"),
    });
    expect(ctx.dagRun).toMatchObject({
      dagId: "ctx_dag",
      runId: "manual__1",
      startDate: new Date("2026-03-04T05:00:00Z"),
      clearNumber: 2,
      partitionKey: "eu",
      partitionDate: new Date("2026-03-01T00:00:00Z"),
      triggeringUserName: "jason",
      note: "backfilled by hand",
    });
    expect(ctx.signal).toBe(SIGNAL);
  });

  it("keeps null partition fields, a zero clear number and a null start date", () => {
    const { logs } = makeLogs();
    const { dagRun } = buildContext(
      makeDetails({ dagRun: { clear_number: 0, start_date: null } }),
      SIGNAL,
      logs,
    );

    expect(dagRun.clearNumber).toBe(0);
    expect(dagRun.startDate).toBeNull();
    expect(dagRun.partitionKey).toBeNull();
    expect(dagRun.partitionDate).toBeNull();
    expect(dagRun.triggeringUserName).toBeNull();
    expect(dagRun.note).toBeNull();
  });

  it("defaults the fields a run context may leave out", () => {
    const { logs } = makeLogs();
    const { dagRun } = buildContext(makeDetails(), SIGNAL, logs);

    expect(dagRun.clearNumber).toBe(0);
    expect(dagRun.partitionDate).toBeNull();
    expect(dagRun.triggeringUserName).toBeNull();
    expect(dagRun.note).toBeNull();
  });

  it("holds the Dag run once", () => {
    const { logs } = makeLogs();
    const ctx = buildContext(makeDetails(), SIGNAL, logs);

    expect(ctx.dagRun).toBe(ctx.ti.dagRun);
    expect(ctx.ti.dagId).toBe(ctx.ti.dagRun.dagId);
    expect(ctx.ti.runId).toBe(ctx.ti.dagRun.runId);
  });

  it("is read-only at every level", () => {
    const { logs } = makeLogs();
    const ctx = buildContext(makeDetails(), SIGNAL, logs);

    for (const frozen of [ctx, ctx.ti, ctx.dagRun]) {
      expect(Object.isFrozen(frozen)).toBe(true);
    }
    expect(() => {
      (ctx.ti as { tryNumber: number }).tryNumber = 9;
    }).toThrow(TypeError);
    expect(() => {
      (ctx.ti as { dagId: string }).dagId = "other";
    }).toThrow(TypeError);
    expect(() => {
      (ctx.dagRun as { clearNumber: number }).clearNumber = 9;
    }).toThrow(TypeError);
  });

  it("gives a mapped instance its map index and a plain one -1", () => {
    const { logs } = makeLogs();

    expect(buildContext(makeDetails({ ti: { map_index: 4 } }), SIGNAL, logs).ti.mapIndex).toBe(4);
    expect(buildContext(makeDetails({ ti: { map_index: -1 } }), SIGNAL, logs).ti.mapIndex).toBe(-1);
    expect(
      buildContext(makeDetails({ ti: { map_index: undefined } }), SIGNAL, logs).ti.mapIndex,
    ).toBe(-1);
  });

  it("gives a mapped instance the size of its expansion and a plain task null", () => {
    const { logs } = makeLogs();

    const mapped = buildContext(
      makeDetails({ ti: { map_index: 1 }, expandedTiCount: 4 }),
      SIGNAL,
      logs,
    );
    const plain = buildContext(makeDetails(), SIGNAL, logs);

    expect(mapped.ti.expandedTiCount).toBe(4);
    expect(plain.ti.expandedTiCount).toBeNull();
    expect(Object.hasOwn(plain.ti, "expandedTiCount")).toBe(true);
  });

  it("gives a rescheduled task its reschedule count and a first run zero", () => {
    const { logs } = makeLogs();

    const again = buildContext(makeDetails({ taskRescheduleCount: 3 }), SIGNAL, logs);
    const first = buildContext(makeDetails(), SIGNAL, logs);

    expect(again.ti.taskRescheduleCount).toBe(3);
    expect(first.ti.taskRescheduleCount).toBe(0);
  });

  it("falls back to now with a warning when the start date cannot be parsed", () => {
    const { logs, warning } = makeLogs();
    const before = Date.now();

    const { ti } = buildContext(makeDetails({ startDate: "not-a-date" }), SIGNAL, logs);

    expect(ti.startDate.getTime()).toBeGreaterThanOrEqual(before);
    expect(warning).toHaveBeenCalledWith("Ignoring unparsable date-time in run context", {
      value: "not-a-date",
    });
  });

  describe("params", () => {
    it("holds the values the supervisor resolved, by name", () => {
      const { logs } = makeLogs();
      const { ti } = buildContext(
        makeDetails({
          params: {
            region: { value: "eu", required: false, json_schema: { enum: ["us", "eu"] } },
            days: { value: 3, required: false },
            note: { value: null, required: false },
            limits: { value: { max: 5 }, required: false },
            unset: { required: false },
          },
        }),
        SIGNAL,
        logs,
      );

      expect(ti.params).toEqual({
        region: "eu",
        days: 3,
        note: null,
        limits: { max: 5 },
        unset: null,
      });
    });

    it("is empty for a task with no params", () => {
      const { logs } = makeLogs();

      expect(buildContext(makeDetails(), SIGNAL, logs).ti.params).toEqual({});
      expect(buildContext(makeDetails({ params: null }), SIGNAL, logs).ti.params).toEqual({});
    });

    it("is read-only", () => {
      const { logs } = makeLogs();
      const { ti } = buildContext(
        makeDetails({ params: { days: { value: 3, required: false } } }),
        SIGNAL,
        logs,
      );

      expect(Object.isFrozen(ti.params)).toBe(true);
      expect(() => {
        (ti.params as Record<string, unknown>)["days"] = 4;
      }).toThrow(TypeError);
    });

    it("fails for a param the supervisor left required, naming it", () => {
      const { logs } = makeLogs();

      expect(() =>
        buildContext(makeDetails({ params: { owner: { required: true } } }), SIGNAL, logs),
      ).toThrow(/Param "owner" has no value: the supervisor did not resolve the params/);
    });
  });
});
