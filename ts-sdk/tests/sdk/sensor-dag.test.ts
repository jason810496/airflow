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

import { afterEach, describe, expect, expectTypeOf, it, vi } from "vitest";

import { BaseOperator } from "../../src/sdk/base-operator.js";
import { getBundleTask, Bundle, BundleTaskKind } from "../../src/sdk/bundle.js";
import { Dag, finalizeDag, getDagTaskRecords, type TaskFactory } from "../../src/sdk/dag.js";
import { defineProviderOperator } from "../../src/sdk/operator-task.js";
import { BaseSensor } from "../../src/sdk/sensor.js";
import type { PokeResult, SensorSettings } from "../../src/sdk/sensor-settings.js";

afterEach(() => {
  vi.unstubAllEnvs();
});

const record = (dag: Dag, taskId: string) => getDagTaskRecords(dag).get(taskId)!;

describe("dag.sensor", () => {
  it("records the task with its settings, defaults applied", () => {
    const dag = new Dag("d");
    dag.sensor("wait", () => false, { mode: "reschedule", pokeInterval: 5, timeout: 120 })();

    expect(record(dag, "wait").sensor).toEqual({
      pokeInterval: 5,
      timeout: 120,
      mode: "reschedule",
      exponentialBackoff: false,
      maxWait: undefined,
      softFail: false,
      neverFail: false,
      silentFail: false,
    });
    expect(record(dag, "wait").fn).toBeTypeOf("function");
  });

  it("keeps the sensor settings out of the task's spec and the rest in it", () => {
    const dag = new Dag("d");
    dag.sensor("wait", () => false, { pokeInterval: 5, retries: 2, queue: "typescript" })();

    expect(record(dag, "wait").spec).toEqual({ retries: 2, queue: "typescript" });
  });

  it("takes the default timeout of the runtime environment when it is declared", () => {
    vi.stubEnv("AIRFLOW__SENSORS__DEFAULT_TIMEOUT", "30");
    const dag = new Dag("d");
    dag.sensor("wait", () => false)();
    dag.sensor("explicit", () => false, { timeout: 7 })();

    expect(record(dag, "wait").sensor).toMatchObject({
      timeout: 30,
      mode: "poke",
      pokeInterval: 60,
    });
    expect(record(dag, "explicit").sensor?.timeout).toBe(7);
  });

  it("allows an execution timeout, which bounds each run", () => {
    const dag = new Dag("d");
    dag.sensor("wait", () => false, { executionTimeout: 30 })();

    expect(record(dag, "wait").spec).toEqual({ executionTimeout: 30 });
  });

  it("wires inputs and edges as a task function does", () => {
    const dag = new Dag("d");
    const produced = dag.task("produce", async () => "/data/report.csv")();
    const wait = dag.sensor("wait", async ({ path }: { path: string }) => path.length > 0, {
      mode: "reschedule",
    })({ path: produced });
    const after = dag.task(
      "after",
      async ({ ready }: { ready: boolean | undefined }) => ready,
    )({
      ready: wait,
    });

    finalizeDag(dag);
    expect(after.taskId).toBe("after");
    expect(wait.taskId).toBe("wait");
  });

  it("returns a factory whose result is the poke value, or undefined", () => {
    const dag = new Dag("d");
    const sensor = dag.sensor("wait", async (): Promise<PokeResult<string>> => false);

    expectTypeOf(sensor).toEqualTypeOf<TaskFactory<void, string | undefined>>();
  });

  it("can be mapped, as a task function can", () => {
    const dag = new Dag("d");
    const files = dag.task("files", async () => ["a", "b"])();
    dag
      .sensor("wait", async ({ file }: { file: string }) => file.length > 0)
      .expand({ file: files });

    expect(record(dag, "wait").sensor).toBeDefined();
  });

  it("takes the group prefix of a task group", () => {
    const dag = new Dag("d");
    const group = dag.taskGroup("checks");
    group.sensor("wait", () => true, { pokeInterval: 3 })();

    expect(record(dag, "checks.wait").sensor?.pokeInterval).toBe(3);
    expect(dag.taskIds).toEqual(["checks.wait"]);
  });

  it("takes the group prefix inside a nested group too", () => {
    const dag = new Dag("d");
    const inner = dag.taskGroup("outer").taskGroup("inner");
    inner.sensor("wait", () => true)();

    expect(dag.taskIds).toEqual(["outer.inner.wait"]);
  });

  it.each([
    ["a negative interval", { pokeInterval: -1 }, /pokeInterval must be a non-negative number/],
    ["a timeout that is not a number", { timeout: "soon" }, /timeout must be a non-negative/],
    ["an unknown mode", { mode: "defer" }, /mode must be "poke" or "reschedule"/],
    ["softFail with neverFail", { softFail: true, neverFail: true }, /mutually exclusive/],
  ])("reports %s when the sensor is declared", (_name, options, message) => {
    const dag = new Dag("d");

    expect(() => dag.sensor("wait", () => false, options as SensorSettings)).toThrowError(message);
    expect(() => dag.sensor("wait", () => false, options as SensorSettings)).toThrowError(
      /Dag "d" task "wait"/,
    );
  });

  it("names the task with its group prefix in a settings error", () => {
    const dag = new Dag("d");

    expect(() => dag.taskGroup("g").sensor("wait", () => false, { pokeInterval: -1 })).toThrowError(
      /Dag "d" task "g.wait"/,
    );
  });

  it("still rejects an option that is neither a task option nor a sensor setting", () => {
    const dag = new Dag("d");

    expect(() => dag.sensor("wait", () => false, { pokeIntervall: 5 } as never)).toThrowError(
      /Unknown option "pokeIntervall"/,
    );
  });

  it("rejects a second id in the options, as a task does", () => {
    const dag = new Dag("d");

    expect(() => dag.sensor("wait", () => false, { taskId: "other" })).toThrowError(
      /give the id once/,
    );
  });

  it.each([
    ["no id", [() => false]],
    ["no poke function", ["wait"]],
    ["a poke that is not a function", ["wait", "yes"]],
  ])("rejects a sensor with %s", (_name, args) => {
    const dag = new Dag("d");

    expect(() => (dag.sensor as (...args: unknown[]) => unknown)(...args)).toThrowError(
      /needs an id and a poke function/,
    );
  });

  it("rejects a poke that takes more than the argument object", () => {
    const dag = new Dag("d");

    expect(() =>
      dag.sensor("wait", ((a: string, b: string) => a + b === "") as never),
    ).toThrowError(/declares 2 parameters/);
  });

  it("rejects a task id used twice", () => {
    const dag = new Dag("d");
    dag.task("wait", async () => 1)();

    expect(() => dag.sensor("wait", () => false)).toThrowError(
      'Task "wait" is already registered for Dag "d"',
    );
  });

  it("cannot be added once the Dag was read", () => {
    const dag = new Dag("d");
    finalizeDag(dag);

    expect(() => dag.sensor("late", () => false)).toThrowError(/cannot be added to Dag "d"/);
  });
});

describe("sensor settings on a task that is not a sensor", () => {
  it("fail when a task function is declared", () => {
    const dag = new Dag("d");

    expect(() => dag.task("plain", async () => 1, { pokeInterval: 5 } as never)).toThrowError(
      'Task "plain" of Dag "d" is not a sensor, so it takes no sensor setting "pokeInterval"',
    );
  });

  it("fail with the id of the task in a group", () => {
    const dag = new Dag("d");

    expect(() =>
      dag.taskGroup("g").task("plain", async () => 1, { mode: "poke" } as never),
    ).toThrowError(/Task "g.plain" of Dag "d" is not a sensor/);
  });

  it("fail for a setup and a teardown", () => {
    const dag = new Dag("d");

    expect(() => dag.setup("prepare", async () => 1, { timeout: 5 } as never)).toThrowError(
      /is not a sensor, so it takes no sensor setting "timeout"/,
    );
    expect(() => dag.teardown("clean", async () => 1, { softFail: true } as never)).toThrowError(
      /is not a sensor, so it takes no sensor setting "softFail"/,
    );
  });

  it("fail for an operator class that is not a sensor", () => {
    class Idle extends BaseOperator<void, undefined> {
      execute(): undefined {
        return undefined;
      }
    }
    const IdleOperator = defineProviderOperator<void, undefined>(
      { module: "my_company.operators", className: "IdleOperator", params: {} },
      Idle,
    );
    const dag = new Dag("d");

    expect(() => dag.task("idle", IdleOperator(), { pokeInterval: 5 })).toThrowError(
      /Task "idle" of Dag "d" is not a sensor/,
    );
    expect(record(dag, "idle")).toBeUndefined();
  });

  it("ignore a setting left undefined", () => {
    const dag = new Dag("d");
    dag.task("plain", async () => 1, { pokeInterval: undefined } as never)();

    expect(record(dag, "plain").sensor).toBeUndefined();
  });
});

describe("an operator class that extends BaseSensor", () => {
  class ReportReady extends BaseSensor<void, string> {
    override settings(): SensorSettings {
      return { mode: "reschedule", pokeInterval: 300, timeout: 600 };
    }

    poke(): PokeResult<string> {
      return { done: true, value: "/r" };
    }
  }
  const ReportReadyOperator = defineProviderOperator<void, string | undefined>(
    { module: "my_company.sensors", className: "ReportReady", params: {} },
    ReportReady,
  );

  it("is a sensor with the settings of its class", () => {
    const dag = new Dag("d");
    dag.task("report", ReportReadyOperator())();

    expect(record(dag, "report").sensor).toMatchObject({
      mode: "reschedule",
      pokeInterval: 300,
      timeout: 600,
    });
    expect(record(dag, "report").operator).toBeDefined();
  });

  it("takes the options of the task over its own settings", () => {
    const dag = new Dag("d");
    dag.task("report", ReportReadyOperator(), { pokeInterval: 120, retries: 1 })();

    expect(record(dag, "report").sensor).toMatchObject({
      mode: "reschedule",
      pokeInterval: 120,
      timeout: 600,
    });
    expect(record(dag, "report").spec).toEqual({ retries: 1 });
  });

  it("checks the settings of its class and the options together", () => {
    const dag = new Dag("d");

    expect(() =>
      dag.task("report", ReportReadyOperator(), { softFail: true, neverFail: true }),
    ).toThrowError(/Dag "d" task "report": softFail and neverFail are mutually exclusive/);
  });

  it("is given to the runtime with its settings", () => {
    const dag = new Dag("d");
    dag.task("report", ReportReadyOperator(), { pokeInterval: 9 })();

    const task = getBundleTask(new Bundle(dag), "d", "report");

    expect(task).toMatchObject({ kind: BundleTaskKind.OPERATOR, sensor: { pokeInterval: 9 } });
  });
});

describe("a sensor in a bundle", () => {
  it("is given to the runtime as a handler with its settings", () => {
    const poke = async () => false;
    const dag = new Dag("d");
    dag.sensor("wait", poke, { pokeInterval: 4 })();
    dag.task("plain", async () => 1)();
    const bundle = new Bundle(dag);

    expect(getBundleTask(bundle, "d", "wait")).toMatchObject({
      kind: BundleTaskKind.HANDLER,
      fn: poke,
      sensor: { pokeInterval: 4 },
    });
    expect(getBundleTask(bundle, "d", "plain")).not.toHaveProperty("sensor");
    expect(bundle.getTaskHandler("d", "wait")).toBe(poke);
  });
});
