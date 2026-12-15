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

import { describe, expect, it } from "vitest";

import { serializeDag } from "../../src/coordinator/serde.js";
import { BaseOperator } from "../../src/sdk/base-operator.js";
import { Dag, finalizeDag } from "../../src/sdk/dag.js";
import { defineProviderOperator } from "../../src/sdk/operator-task.js";
import { BaseSensor } from "../../src/sdk/sensor.js";
import type { PokeResult } from "../../src/sdk/sensor-settings.js";
import { serializeSensorSettings, resolveSensorSettings } from "../../src/sdk/sensor-settings.js";

type Json = Record<string, unknown>;

function serialize(dag: Dag): Json {
  finalizeDag(dag);
  return serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Json;
}

function tasksOf(serialized: Json): Map<string, Json> {
  const tasks = serialized["tasks"] as { __var: Json }[];
  return new Map(tasks.map(({ __var }) => [__var["task_id"] as string, __var]));
}

const SENSOR_KEYS = [
  "_is_sensor",
  "reschedule",
  "mode",
  "poke_interval",
  "timeout",
  "exponential_backoff",
  "max_wait",
  "soft_fail",
  "never_fail",
  "silent_fail",
];

function sensorKeysOf(task: Json | undefined): Json {
  return Object.fromEntries(
    Object.entries(task ?? {}).filter(([key]) => SENSOR_KEYS.includes(key)),
  );
}

describe("the serialized task of a sensor", () => {
  it("writes the flag and the settings of a reschedule sensor under Python's names", () => {
    const dag = new Dag("d");
    dag.sensor("wait", () => false, { mode: "reschedule", pokeInterval: 5, timeout: 300 })();

    expect(sensorKeysOf(tasksOf(serialize(dag)).get("wait"))).toEqual({
      _is_sensor: true,
      reschedule: true,
      mode: "reschedule",
      poke_interval: 5,
      timeout: 300,
    });
  });

  it("writes reschedule false for a poke sensor, and the defaults it was given", () => {
    const dag = new Dag("d");
    dag.sensor("wait", () => false)();

    expect(sensorKeysOf(tasksOf(serialize(dag)).get("wait"))).toEqual({
      _is_sensor: true,
      reschedule: false,
      mode: "poke",
      poke_interval: 60,
      timeout: 604800,
    });
  });

  it("writes backoff, max wait and the failure switches only when they are set", () => {
    const dag = new Dag("d");
    dag.sensor("backoff", () => false, {
      mode: "reschedule",
      exponentialBackoff: true,
      maxWait: 8,
      timeout: 60,
    })();
    dag.sensor("soft", () => false, { softFail: true, timeout: 60 })();
    dag.sensor("never", () => false, { neverFail: true, timeout: 60 })();
    dag.sensor("silent", () => false, { silentFail: true, timeout: 60 })();
    const tasks = tasksOf(serialize(dag));

    expect(tasks.get("backoff")).toMatchObject({ exponential_backoff: true, max_wait: 8 });
    expect(tasks.get("backoff")).not.toHaveProperty("soft_fail");
    expect(tasks.get("soft")).toMatchObject({ soft_fail: true });
    expect(tasks.get("soft")).not.toHaveProperty("exponential_backoff");
    expect(tasks.get("soft")).not.toHaveProperty("max_wait");
    expect(tasks.get("never")).toMatchObject({ never_fail: true });
    expect(tasks.get("silent")).toMatchObject({ silent_fail: true });
  });

  it("writes a max wait of zero, which sets no limit", () => {
    const dag = new Dag("d");
    dag.sensor("wait", () => false, { exponentialBackoff: true, maxWait: 0 })();

    expect(tasksOf(serialize(dag)).get("wait")).toMatchObject({ max_wait: 0 });
  });

  it("writes the timeout the environment gives a sensor that sets none", () => {
    process.env["AIRFLOW__SENSORS__DEFAULT_TIMEOUT"] = "45";
    try {
      const dag = new Dag("d");
      dag.sensor("wait", () => false)();

      expect(tasksOf(serialize(dag)).get("wait")).toMatchObject({ timeout: 45 });
    } finally {
      delete process.env["AIRFLOW__SENSORS__DEFAULT_TIMEOUT"];
    }
  });

  it("keeps the other keys of a task and its options", () => {
    const dag = new Dag("d", { queue: "typescript" });
    dag.sensor("wait", () => false, { retries: 2, executionTimeout: 30, pokeInterval: 5 })();
    const task = tasksOf(serialize(dag)).get("wait");

    expect(task).toMatchObject({
      task_type: "TypeScriptOperator",
      is_stub: true,
      retries: 2,
      queue: "typescript",
    });
    expect(task).toHaveProperty("execution_timeout");
    // The sensor's own settings are not task options.
    expect(task).not.toHaveProperty("pokeInterval");
  });

  it("writes the settings of a sensor in a task group under the group's id", () => {
    const dag = new Dag("d");
    dag.taskGroup("checks").sensor("wait", () => false, { pokeInterval: 3 })();

    expect(tasksOf(serialize(dag)).get("checks.wait")).toMatchObject({
      _is_sensor: true,
      poke_interval: 3,
    });
  });

  it("writes nothing sensor-like for a task function", () => {
    const dag = new Dag("d");
    dag.task("plain", async () => 1)();

    expect(sensorKeysOf(tasksOf(serialize(dag)).get("plain"))).toEqual({});
  });

  it("keeps the settings of a mapped sensor in partial_kwargs, and only the flag at the top", () => {
    const dag = new Dag("d");
    const files = dag.task("files", async () => ["a", "b"])();
    dag
      .sensor("wait", async ({ file }: { file: string }) => file.length > 0, {
        mode: "reschedule",
        pokeInterval: 5,
        timeout: 60,
      })
      .expand({ file: files });
    const task = tasksOf(serialize(dag)).get("wait")!;
    const partial = task["partial_kwargs"] as Json;

    expect(task).toMatchObject({ _is_sensor: true, _is_mapped: true });
    expect(sensorKeysOf(task)).toEqual({ _is_sensor: true });
    expect(partial).toMatchObject({
      reschedule: true,
      mode: "reschedule",
      poke_interval: 5,
      timeout: 60,
    });
  });

  describe("of an operator class", () => {
    class Idle extends BaseOperator<void, undefined> {
      execute(): undefined {
        return undefined;
      }
    }
    class ReportReady extends BaseSensor<void, string> {
      override settings() {
        return { mode: "reschedule", pokeInterval: 300, timeout: 600 } as const;
      }

      poke(): PokeResult<string> {
        return true;
      }
    }
    const IdleOperator = defineProviderOperator<void, undefined>(
      { module: "my_company.operators", className: "IdleOperator", params: {} },
      Idle,
    );
    const ReportReadyOperator = defineProviderOperator<void, string | undefined>(
      { module: "my_company.sensors", className: "ReportReady", params: {} },
      ReportReady,
    );

    it("writes the settings of its class beside the module of the operator", () => {
      const dag = new Dag("d");
      dag.task("report", ReportReadyOperator())();
      const task = tasksOf(serialize(dag)).get("report");

      expect(task).toMatchObject({
        task_type: "ReportReady",
        _task_module: "my_company.sensors",
        _is_sensor: true,
        reschedule: true,
        mode: "reschedule",
        poke_interval: 300,
        timeout: 600,
      });
    });

    it("writes the options of the task over the settings of its class", () => {
      const dag = new Dag("d");
      dag.task("report", ReportReadyOperator(), { pokeInterval: 120, mode: "poke" })();

      expect(tasksOf(serialize(dag)).get("report")).toMatchObject({
        reschedule: false,
        mode: "poke",
        poke_interval: 120,
        timeout: 600,
      });
    });

    it("writes no sensor key for an operator class that is not a sensor", () => {
      const dag = new Dag("d");
      dag.task("idle", IdleOperator())();

      expect(sensorKeysOf(tasksOf(serialize(dag)).get("idle"))).toEqual({});
    });
  });
});

describe("serializeSensorSettings", () => {
  it("leaves out each setting that is at its default", () => {
    const keys = serializeSensorSettings(resolveSensorSettings("t", { timeout: 10 }));

    expect(Object.keys(keys).sort()).toEqual(["mode", "poke_interval", "reschedule", "timeout"]);
  });
});
