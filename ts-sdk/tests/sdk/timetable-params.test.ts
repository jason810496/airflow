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

// The schedule builders against the parameters of Airflow's built-in timetables. The snapshot in
// `schema/timetable-params.json` is generated in core and copied here, so a parameter Airflow adds
// to a timetable fails this test until a builder can send it.

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

import { Asset } from "../../src/sdk/assets.js";
import * as schedules from "../../src/sdk/schedules.js";
import { timetableParseForm, type Timetable } from "../../src/sdk/timetable.js";

interface Snapshot {
  readonly [path: string]: { readonly params: readonly { readonly name: string }[] };
}

const SNAPSHOT = JSON.parse(
  readFileSync(
    fileURLToPath(new URL("../../schema/timetable-params.json", import.meta.url)),
    "utf8",
  ),
) as Snapshot;

// Python's `presorted` says the dates are already in order. `events()` always sorts them.
const NOT_SENT = new Map([["airflow.timetables.events.EventsTimetable", new Set(["presorted"])]]);

// Built by the partition builders, which come with the partition mappers.
const WITHOUT_BUILDER = new Set(["airflow.timetables.simple.PartitionedAssetTimetable"]);

const orders = new Asset({ name: "orders" });
const nightly = schedules.cron("0 3 * * *", "UTC");

// Every builder, called with every option it takes.
const FULL: readonly (readonly [string, () => Timetable])[] = [
  ["cron", () => schedules.cron("0 3 * * *", "UTC", { interval: 60, runImmediately: true })],
  ["cronDataInterval", () => schedules.cronDataInterval("0 3 * * *", "UTC")],
  [
    "multipleCron",
    () => schedules.multipleCron(["0 3 * * *"], "UTC", { interval: 60, runImmediately: 30 }),
  ],
  [
    "cronPartition",
    () =>
      schedules.cronPartition("0 3 * * *", "UTC", {
        runOffset: 1,
        runImmediately: false,
        keyFormat: "%Y-%m-%d",
      }),
  ],
  ["delta", () => schedules.delta(3600, { interval: 60 })],
  ["deltaDataInterval", () => schedules.deltaDataInterval(3600)],
  [
    "events",
    () =>
      schedules.events(["2026-12-31T00:00:00Z"], { restrictToEvents: true, description: "Days" }),
  ],
  ["once", () => schedules.once()],
  ["continuous", () => schedules.continuous()],
  ["none", () => schedules.none()],
  ["partitionedAtRuntime", () => schedules.partitionedAtRuntime()],
  ["asset", () => schedules.asset(orders, { batchAssetEvents: true })],
  ["assetOrTime", () => schedules.assetOrTime(orders, nightly, { batchAssetEvents: true })],
  ["assetAndTime", () => schedules.assetAndTime(orders, nightly)],
];

const emitted = new Map<string, Set<string>>();
for (const [, build] of FULL) {
  const { __type, __kwargs } = timetableParseForm(build());
  const keys = emitted.get(__type) ?? new Set<string>();
  Object.keys(__kwargs).forEach((key) => keys.add(key));
  emitted.set(__type, keys);
}

const parameters = (path: string) => SNAPSHOT[path]!.params.map(({ name }) => name);

describe("the schedule builders and the parameters of Airflow's timetables", () => {
  it.each(FULL)("%s names a built-in timetable and sends only its parameters", (_name, build) => {
    const { __type, __kwargs } = timetableParseForm(build());

    expect(SNAPSHOT[__type], `${__type} is not in the snapshot`).toBeDefined();
    for (const key of Object.keys(__kwargs)) {
      expect(parameters(__type), `${__type} has no parameter ${key}`).toContain(key);
    }
  });

  it.each([...emitted])("%s has every parameter reachable from a builder option", (path, keys) => {
    const skipped = NOT_SENT.get(path) ?? new Set<string>();
    const missing = parameters(path).filter((name) => !keys.has(name) && !skipped.has(name));

    expect(missing).toEqual([]);
  });

  it("has a builder for every built-in timetable", () => {
    const timetables = Object.keys(SNAPSHOT).filter((path) =>
      path.startsWith("airflow.timetables."),
    );
    const withoutBuilder = timetables.filter((path) => !emitted.has(path));

    expect(withoutBuilder.sort()).toEqual([...WITHOUT_BUILDER]);
  });
});
