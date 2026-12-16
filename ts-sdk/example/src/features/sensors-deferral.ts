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

// Sensors in both authoring modes.
//
// `ts_sensors` is a Dag definition. `arm_flag` sets a Variable after 25 seconds, and most sensors
// wait for it, each in a different mode or with a different setting: `wait_reschedule` and
// `wait_backoff` reschedule, `wait_poke` keeps its slot, `wait_class` is a `BaseSensor` class,
// `wait_mapped` is a mapped sensor, and `checks.wait_in_group` sits in a task group. `times_out`,
// `times_out_soft`, `flaky_silent` and `broken_never_fail` never see the flag and end by their
// timeout or failure setting. `summarize` runs after all of them.
// `ts_sensors_default_timeout` has a sensor with no `timeout`, so it ends at `[sensors] default_timeout`.
// `ts_sensors_stub` is a Python Dag whose `wait_for_report` stub task runs a `TaskHandler.sensor`.

import {
  BaseSensor,
  Bundle,
  Dag,
  TaskHandler,
  defineProviderOperator,
  getClient,
  getContext,
  type PokeResult,
  type SensorSettings,
} from "@apache-airflow/ts-sdk";

const FLAG = "ts_sensors_flag";
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function ready(): Promise<boolean> {
  return (await getClient().getVariable(FLAG)) === `${getContext().ti.runId}:ready`;
}

export const dag = new Dag("ts_sensors", {
  catchup: false,
  queue: "typescript",
  tags: ["typescript", "sensors"],
});

// Runs beside the sensors and flips the flag they wait for.
dag.task("arm_flag", async () => {
  await sleep(25_000);
  await getClient().setVariable(FLAG, `${getContext().ti.runId}:ready`);
  return "armed";
})();

const waitReschedule = dag.sensor(
  "wait_reschedule",
  async () =>
    (await ready())
      ? { done: true, value: { reschedules: getContext().ti.taskRescheduleCount } }
      : false,
  { mode: "reschedule", pokeInterval: 5, timeout: 300 },
)();

const waitPoke = dag.sensor(
  "wait_poke",
  async () => ((await ready()) ? { done: true, value: "poke-ready" } : false),
  { mode: "poke", pokeInterval: 2, timeout: 300 },
)();

const waitBackoff = dag.sensor(
  "wait_backoff",
  async () =>
    (await ready())
      ? { done: true, value: { reschedules: getContext().ti.taskRescheduleCount } }
      : false,
  { mode: "reschedule", pokeInterval: 2, exponentialBackoff: true, maxWait: 8, timeout: 300 },
)();

const timesOut = dag.sensor("times_out", () => false, {
  mode: "reschedule",
  pokeInterval: 3,
  timeout: 8,
  retries: 2,
})();

const timesOutSoft = dag.sensor("times_out_soft", () => false, {
  mode: "reschedule",
  pokeInterval: 3,
  timeout: 8,
  softFail: true,
})();

let calls = 0;
const flaky = dag.sensor(
  "flaky_silent",
  () => {
    calls += 1;
    if (calls < 4) throw new Error(`flaky poke ${calls}`);
    return { done: true, value: { calls } };
  },
  { mode: "poke", pokeInterval: 1, silentFail: true },
)();

const broken = dag.sensor(
  "broken_never_fail",
  () => {
    throw new Error("always broken");
  },
  { mode: "poke", pokeInterval: 1, neverFail: true },
)();

// A sensor written as a class, as a provider ships one.
class VariableSensor extends BaseSensor<void, string> {
  override settings(): SensorSettings {
    return { mode: "reschedule", pokeInterval: 10 };
  }

  async poke(): Promise<PokeResult<string>> {
    return (await ready()) ? { done: true, value: "class-ready" } : false;
  }
}
const VariableSensorOperator = defineProviderOperator<void, string | undefined>(
  { module: "ts_example.sensors", className: "VariableSensor", params: {} },
  VariableSensor,
);
// The task option wins over the class's `settings()`.
const waitClass = dag.task("wait_class", VariableSensorOperator(), {
  pokeInterval: 5,
  timeout: 300,
})();

const instances = dag.task("instances", async () => [1, 2])();
const waitMapped = dag
  .sensor(
    "wait_mapped",
    async ({ n }: { n: number }) => ((await ready()) ? { done: true, value: n } : false),
    {
      mode: "reschedule",
      pokeInterval: 5,
      timeout: 300,
    },
  )
  .expand({ n: instances });

const waitInGroup = dag
  .taskGroup("checks")
  .sensor(
    "wait_in_group",
    async () => ((await ready()) ? { done: true, value: "group-ready" } : false),
    {
      mode: "reschedule",
      pokeInterval: 5,
      timeout: 300,
    },
  )();

const summarize = dag.task("summarize", async () => "all sensors ended", {
  triggerRule: "all_done",
})();
for (const sensor of [
  waitReschedule,
  waitPoke,
  waitBackoff,
  timesOut,
  timesOutSoft,
  flaky,
  broken,
  waitClass,
  waitInGroup,
]) {
  sensor.before(summarize);
}
waitMapped.before(summarize);

export const defaultTimeoutDag = new Dag("ts_sensors_default_timeout", {
  catchup: false,
  queue: "typescript",
  tags: ["typescript", "sensors"],
});
defaultTimeoutDag.sensor("never_ready", () => false, { mode: "reschedule", pokeInterval: 30 })();

const STUB_DAG = "ts_sensors_stub";
const bundle = new Bundle();
bundle.register(
  dag,
  defaultTimeoutDag,
  TaskHandler.sensor(
    STUB_DAG,
    "wait_for_report",
    async () => (await getClient().getVariable("ts_sensors_stub_ready")) === "yes",
    { mode: "reschedule", pokeInterval: 5, timeout: 120 },
  ),
  new TaskHandler(STUB_DAG, "publish_report", async () => "published"),
);
await bundle.serve();
