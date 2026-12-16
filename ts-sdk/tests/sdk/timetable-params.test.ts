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

// The schedule and mapper builders against the parameters of Airflow's built-in timetables,
// partition mappers, windows and wait policies. The snapshot in `schema/timetable-params.json` is
// generated in core and copied here, so a parameter Airflow adds to one of them fails this test
// until a builder can send it.

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

import { Asset } from "../../src/sdk/assets.js";
import * as mappers from "../../src/sdk/mappers.js";
import {
  PartitionMapper,
  partitionMapperParseForm,
  readWaitPolicy,
  readWindow,
  Window,
} from "../../src/sdk/partition-mapper.js";
import * as schedules from "../../src/sdk/schedules.js";
import { Timetable, timetableParseForm } from "../../src/sdk/timetable.js";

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
  [
    "partitionedAsset",
    () =>
      schedules.partitionedAsset(orders, {
        defaultMapper: mappers.identity(),
        mappers: [[orders, mappers.identity()]],
        batchAssetEvents: true,
      }),
  ],
];

const temporal = {
  timezone: "UTC",
  inputFormat: "%Y-%m-%d",
  outputFormat: "%Y-%m",
  maxDownstreamKeys: 1,
};
const two = [mappers.identity(), mappers.identity()];

// Every mapper, window and wait policy builder, called with every option it takes.
const FULL_MAPPERS: readonly (readonly [string, () => unknown])[] = [
  ["identity", () => mappers.identity({ maxDownstreamKeys: 1 })],
  ["fixedKey", () => mappers.fixedKey("all", { maxDownstreamKeys: 1 })],
  ["allowedKey", () => mappers.allowedKey(["a"], { maxDownstreamKeys: 1 })],
  ["startOfHour", () => mappers.startOfHour(temporal)],
  ["startOfDay", () => mappers.startOfDay(temporal)],
  ["startOfWeek", () => mappers.startOfWeek(temporal)],
  ["startOfMonth", () => mappers.startOfMonth(temporal)],
  ["startOfQuarter", () => mappers.startOfQuarter(temporal)],
  ["startOfYear", () => mappers.startOfYear(temporal)],
  ["chain", () => mappers.chain(two, { maxDownstreamKeys: 1 })],
  ["product", () => mappers.product(two, { delimiter: ";", maxDownstreamKeys: 1 })],
  [
    "rollup",
    () =>
      mappers.rollup({
        upstream: mappers.startOfDay(),
        window: mappers.dayWindow(),
        waitPolicy: mappers.waitForAll(),
        maxDownstreamKeys: 1,
      }),
  ],
  [
    "fanOut",
    () =>
      mappers.fanOut({
        upstream: mappers.startOfDay(),
        window: mappers.dayWindow(),
        downstream: mappers.startOfHour(),
        maxDownstreamKeys: 1,
      }),
  ],
  ["hourWindow", () => mappers.hourWindow({ direction: "backward" })],
  ["dayWindow", () => mappers.dayWindow({ direction: "backward" })],
  ["weekWindow", () => mappers.weekWindow({ direction: "backward" })],
  ["monthWindow", () => mappers.monthWindow({ direction: "backward" })],
  ["quarterWindow", () => mappers.quarterWindow({ direction: "backward" })],
  ["yearWindow", () => mappers.yearWindow({ direction: "backward" })],
  ["segmentWindow", () => mappers.segmentWindow(["a"])],
  ["waitForAll", () => mappers.waitForAll()],
  ["minimumCount", () => mappers.minimumCount(2)],
];

interface Sent {
  readonly __type: string;
  readonly __kwargs: Readonly<Record<string, unknown>>;
}

function sentBy(value: unknown): Sent {
  if (value instanceof Timetable) return timetableParseForm(value);
  if (value instanceof PartitionMapper) return partitionMapperParseForm(value);
  if (value instanceof Window) return readWindow(value, "window");
  return readWaitPolicy(value, "wait policy");
}

const BUILDERS: readonly (readonly [string, () => unknown])[] = [...FULL, ...FULL_MAPPERS];

const emitted = new Map<string, Set<string>>();
for (const [, build] of BUILDERS) {
  const { __type, __kwargs } = sentBy(build());
  const keys = emitted.get(__type) ?? new Set<string>();
  Object.keys(__kwargs).forEach((key) => keys.add(key));
  emitted.set(__type, keys);
}

const parameters = (path: string) => SNAPSHOT[path]!.params.map(({ name }) => name);

describe("the builders and the parameters of Airflow's timetables and partition mappers", () => {
  it.each(BUILDERS)("%s names a built-in class and sends only its parameters", (_name, build) => {
    const { __type, __kwargs } = sentBy(build());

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

  it("has a builder for every built-in timetable, partition mapper, window and wait policy", () => {
    const withoutBuilder = Object.keys(SNAPSHOT).filter((path) => !emitted.has(path));

    expect(withoutBuilder).toEqual([]);
  });
});
