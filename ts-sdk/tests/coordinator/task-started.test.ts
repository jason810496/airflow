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

// What the runtime tells the supervisor about a task, for the listeners that run for it.

import { describe, expect, it, vi } from "vitest";

import { createTaskAssets } from "../../src/coordinator/assets.js";
import type { CommChannel } from "../../src/coordinator/comm-channel.js";
import type { LogChannel } from "../../src/coordinator/log-channel.js";
import type { StartupDetails } from "../../src/coordinator/protocol.js";
import { buildTaskStarted, sendTaskStarted } from "../../src/coordinator/task-started.js";
import { Asset } from "../../src/sdk/assets.js";
import { Dag } from "../../src/sdk/dag.js";
import * as schedules from "../../src/sdk/schedules.js";

const DETAILS = { ti_context: {} } as unknown as StartupDetails;

function describeTask(dag: Dag, taskId = "load") {
  const spec = dag.spec;
  const assets = createTaskAssets(DETAILS, {
    inlets: [],
    outlets: [],
    schedule: spec.schedule,
  });
  return buildTaskStarted(dag, taskId, assets);
}

function dagWithTask(spec: ConstructorParameters<typeof Dag>[1] = {}): Dag {
  const dag = new Dag("reports", spec);
  dag.task("load", async () => undefined)();
  return dag;
}

describe("buildTaskStarted", () => {
  it("describes a plain task of a Dag with no schedule", () => {
    expect(describeTask(dagWithTask())).toEqual({
      type: "TaskStarted",
      task_type: "TypeScriptOperator",
      owner: "airflow",
      inlets: [],
      outlets: [],
      dag: {
        owner: "airflow",
        tags: [],
        timetable: { __type: "airflow.timetables.simple.NullTimetable", __var: {} },
      },
    });
  });

  it.each([
    ["@once", "airflow.timetables.simple.OnceTimetable"],
    ["@continuous", "airflow.timetables.simple.ContinuousTimetable"],
  ])("writes the stored form of the %s schedule", (schedule, type) => {
    expect(describeTask(dagWithTask({ schedule })).dag.timetable).toEqual({
      __type: type,
      __var: {},
    });
  });

  it("writes a cron string as the trigger timetable that Airflow builds by default", () => {
    expect(describeTask(dagWithTask({ schedule: "@daily" })).dag.timetable).toEqual({
      __type: "airflow.timetables.trigger.CronTriggerTimetable",
      __var: { expression: "@daily", timezone: "UTC", interval: 0, run_immediately: false },
    });
  });

  it("sends a Timetable as the class path and the arguments the Dag declared", () => {
    const schedule = schedules.cron("0 6 * * *", "Europe/Berlin");

    expect(describeTask(dagWithTask({ schedule })).dag.timetable).toEqual({
      __type: "airflow.timetables.trigger.CronTriggerTimetable",
      __kwargs: expect.objectContaining({
        expression: "0 6 * * *",
        timezone: "Europe/Berlin",
      }) as unknown,
    });
  });

  it("joins the sorted owners of the Dag's tasks, and takes the task's own", () => {
    const dag = new Dag("reports");
    dag.task("load", async () => undefined, { owner: "etl" })();
    dag.task("report", async () => undefined, { owner: "bi" })();
    dag.task("notify", async () => undefined)();

    const started = describeTask(dag);

    expect(started.owner).toBe("etl");
    expect(started.dag.owner).toBe("airflow, bi, etl");
  });

  it("lists the assets the task declares, not the ones the Dag schedules on", () => {
    const orders = new Asset({ name: "orders", uri: "s3://bucket/orders" });
    const dag = new Dag("reports", { schedule: schedules.asset(orders) });
    dag.task("load", async () => undefined, {
      inlets: [orders],
      outlets: [Asset.ref({ name: "x" })],
    })();
    const assets = createTaskAssets(DETAILS, {
      inlets: [orders],
      outlets: [Asset.ref({ name: "x" })],
      schedule: dag.spec.schedule,
    });

    const started = buildTaskStarted(dag, "load", assets);

    expect(started.inlets).toEqual([{ type: "Asset", name: "orders", uri: "s3://bucket/orders" }]);
    expect(started.outlets).toEqual([{ type: "AssetNameRef", name: "x" }]);
  });

  it("sends the tags of the Dag as a copy", () => {
    const dag = dagWithTask({ tags: ["etl"] });

    const tags = describeTask(dag).dag.tags;

    expect(tags).toEqual(["etl"]);
    expect(Object.isFrozen(tags)).toBe(false);
  });
});

describe("sendTaskStarted", () => {
  const started = describeTask(dagWithTask());

  function fakeLogs() {
    const logs = { debug: vi.fn(), info: vi.fn(), warning: vi.fn(), error: vi.fn() };
    return { logs: logs as unknown as LogChannel, mock: logs };
  }

  it("sends the message and waits for the reply", async () => {
    const request = vi.fn(async (_body: unknown) => ({ body: { type: "OKResponse", ok: true } }));
    const { logs, mock } = fakeLogs();

    await sendTaskStarted({ request } as unknown as CommChannel, logs, started);

    expect(request).toHaveBeenCalledExactlyOnceWith(started);
    expect(mock.warning).not.toHaveBeenCalled();
  });

  it("logs a refusal and does not throw", async () => {
    const request = vi.fn(async (_body: unknown) => ({
      body: { type: "ErrorResponse", error: "GENERIC_ERROR" },
    }));
    const { logs, mock } = fakeLogs();

    await sendTaskStarted({ request } as unknown as CommChannel, logs, started);

    expect(mock.warning).toHaveBeenCalledWith("Supervisor did not take TaskStarted", {
      error: "GENERIC_ERROR",
    });
  });

  it("logs a message that cannot be sent and does not throw", async () => {
    const request = vi.fn(async (_body: unknown): Promise<never> => {
      throw new Error("Comm channel closed");
    });
    const { logs, mock } = fakeLogs();

    await sendTaskStarted({ request } as unknown as CommChannel, logs, started);

    expect(mock.warning).toHaveBeenCalledWith("Could not send TaskStarted", {
      error: "Comm channel closed",
    });
  });
});
