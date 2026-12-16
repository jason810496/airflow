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

import { brand } from "../../src/sdk/brand.js";
import * as mappers from "../../src/sdk/mappers.js";
import {
  hasPartitionMapperBrand,
  PartitionMapper,
  partitionMapperParseForm,
  WaitPolicy,
  Window,
  readWaitPolicy,
  readWindow,
  type PartitionMapperParseForm,
} from "../../src/sdk/partition-mapper.js";
import { partitionMapperRef } from "../../src/sdk/python.js";

const M = "airflow.partition_mappers.";
const sent = (value: unknown) => partitionMapperParseForm(value as PartitionMapper);
const windowSent = (value: unknown) => readWindow(value, "window");
const policySent = (value: unknown) => readWaitPolicy(value, "policy");

describe("the partition mapper builders", () => {
  it.each<[string, () => PartitionMapper, PartitionMapperParseForm]>([
    ["identity", () => mappers.identity(), { __type: `${M}identity.IdentityMapper`, __kwargs: {} }],
    [
      "identity with a limit",
      () => mappers.identity({ maxDownstreamKeys: 3 }),
      { __type: `${M}identity.IdentityMapper`, __kwargs: { max_downstream_keys: 3 } },
    ],
    [
      "fixedKey",
      () => mappers.fixedKey("all", { maxDownstreamKeys: 1 }),
      {
        __type: `${M}fixed_key.FixedKeyMapper`,
        __kwargs: { downstream_key: "all", max_downstream_keys: 1 },
      },
    ],
    [
      "allowedKey",
      () => mappers.allowedKey(["eu", "us"]),
      { __type: `${M}allowed_key.AllowedKeyMapper`, __kwargs: { allowed_keys: ["eu", "us"] } },
    ],
    [
      "startOfHour",
      () => mappers.startOfHour(),
      { __type: `${M}temporal.StartOfHourMapper`, __kwargs: {} },
    ],
    [
      "startOfDay with every option",
      () =>
        mappers.startOfDay({
          timezone: "Europe/Amsterdam",
          inputFormat: "%Y-%m-%dT%H",
          outputFormat: "%Y-%m-%d",
          maxDownstreamKeys: 2,
        }),
      {
        __type: `${M}temporal.StartOfDayMapper`,
        __kwargs: {
          timezone: "Europe/Amsterdam",
          input_format: "%Y-%m-%dT%H",
          output_format: "%Y-%m-%d",
          max_downstream_keys: 2,
        },
      },
    ],
    [
      "startOfWeek",
      () => mappers.startOfWeek({ timezone: "UTC" }),
      { __type: `${M}temporal.StartOfWeekMapper`, __kwargs: { timezone: "UTC" } },
    ],
    [
      "startOfMonth",
      () => mappers.startOfMonth({ inputFormat: "%Y-%m-%d" }),
      {
        __type: `${M}temporal.StartOfMonthMapper`,
        __kwargs: { input_format: "%Y-%m-%d" },
      },
    ],
    [
      "startOfQuarter",
      () => mappers.startOfQuarter({ outputFormat: "%Y-Q{quarter}" }),
      {
        __type: `${M}temporal.StartOfQuarterMapper`,
        __kwargs: { output_format: "%Y-Q{quarter}" },
      },
    ],
    [
      "startOfYear",
      () => mappers.startOfYear({ maxDownstreamKeys: 12 }),
      { __type: `${M}temporal.StartOfYearMapper`, __kwargs: { max_downstream_keys: 12 } },
    ],
  ])("%s sends the Airflow class and its Python argument names", (_name, build, form) => {
    const mapper = build();

    expect(hasPartitionMapperBrand(mapper)).toBe(true);
    expect(sent(mapper)).toEqual(form);
  });

  it("chains and products the forms of the mappers it is given", () => {
    const chained = mappers.chain([mappers.startOfHour(), mappers.fixedKey("all")], {
      maxDownstreamKeys: 10,
    });
    const product = mappers.product([mappers.identity(), mappers.allowedKey(["eu"])], {
      delimiter: ";",
      maxDownstreamKeys: 4,
    });

    expect(sent(chained)).toEqual({
      __type: `${M}chain.ChainMapper`,
      __kwargs: {
        mappers: [
          { __type: `${M}temporal.StartOfHourMapper`, __kwargs: {} },
          { __type: `${M}fixed_key.FixedKeyMapper`, __kwargs: { downstream_key: "all" } },
        ],
        max_downstream_keys: 10,
      },
    });
    expect(sent(product)).toEqual({
      __type: `${M}product.ProductMapper`,
      __kwargs: {
        mappers: [
          { __type: `${M}identity.IdentityMapper`, __kwargs: {} },
          { __type: `${M}allowed_key.AllowedKeyMapper`, __kwargs: { allowed_keys: ["eu"] } },
        ],
        delimiter: ";",
        max_downstream_keys: 4,
      },
    });
  });

  it("takes three or more mappers in a chain or a product, and a mapper a plugin registers", () => {
    const plugin = partitionMapperRef("my_plugin.mappers.Fiscal", { start_month: 4 });
    const form = sent(mappers.chain([mappers.identity(), plugin, mappers.identity()]));

    expect(form.__kwargs["mappers"]).toHaveLength(3);
    expect((form.__kwargs["mappers"] as unknown[])[1]).toEqual({
      __type: "my_plugin.mappers.Fiscal",
      __kwargs: { start_month: 4 },
    });
    expect(sent(mappers.product([plugin, plugin, plugin])).__kwargs["mappers"]).toHaveLength(3);
  });

  it("sends a rollup with its window and wait policy", () => {
    const rollup = mappers.rollup({
      upstream: mappers.startOfMonth({ inputFormat: "%Y-%m-%d" }),
      window: mappers.monthWindow(),
      waitPolicy: mappers.minimumCount(-2),
      maxDownstreamKeys: 5,
    });

    expect(sent(rollup)).toEqual({
      __type: `${M}base.RollupMapper`,
      __kwargs: {
        upstream_mapper: {
          __type: `${M}temporal.StartOfMonthMapper`,
          __kwargs: { input_format: "%Y-%m-%d" },
        },
        window: { __type: `${M}window.MonthWindow`, __kwargs: {} },
        wait_policy: { __type: `${M}wait_policy.MinimumCount`, __kwargs: { n: -2 } },
        max_downstream_keys: 5,
      },
    });
  });

  it("leaves the wait policy of a rollup out unless the author sets it", () => {
    const rollup = mappers.rollup({
      upstream: mappers.startOfHour(),
      window: mappers.hourWindow(),
    });

    expect(sent(rollup).__kwargs).not.toHaveProperty("wait_policy");
  });

  it("sends a categorical rollup of text keys", () => {
    const rollup = mappers.rollup({
      upstream: mappers.fixedKey("all_regions"),
      window: mappers.segmentWindow(["eu", "us"]),
      waitPolicy: mappers.waitForAll(),
    });

    expect(sent(rollup).__kwargs).toEqual({
      upstream_mapper: {
        __type: `${M}fixed_key.FixedKeyMapper`,
        __kwargs: { downstream_key: "all_regions" },
      },
      window: { __type: `${M}window.SegmentWindow`, __kwargs: { segments: ["eu", "us"] } },
      wait_policy: { __type: `${M}wait_policy.WaitForAll`, __kwargs: {} },
    });
  });

  it("sends a fan-out with and without a downstream mapper", () => {
    const week = mappers.fanOut({
      upstream: mappers.startOfWeek(),
      window: mappers.weekWindow({ direction: "backward" }),
      maxDownstreamKeys: 7,
    });
    const segments = mappers.fanOut({
      upstream: mappers.identity(),
      window: mappers.segmentWindow(["eu", "us"]),
      downstream: mappers.identity(),
    });

    expect(sent(week)).toEqual({
      __type: `${M}temporal.FanOutMapper`,
      __kwargs: {
        upstream_mapper: { __type: `${M}temporal.StartOfWeekMapper`, __kwargs: {} },
        window: { __type: `${M}window.WeekWindow`, __kwargs: { direction: "backward" } },
        max_downstream_keys: 7,
      },
    });
    expect(sent(segments).__kwargs).toMatchObject({
      downstream_mapper: { __type: `${M}identity.IdentityMapper`, __kwargs: {} },
    });
  });

  it("keeps what it was given frozen", () => {
    const form = sent(mappers.chain([mappers.identity(), mappers.identity()]));

    expect(Object.isFrozen(form)).toBe(true);
    expect(Object.isFrozen(form.__kwargs["mappers"])).toBe(true);
  });
});

describe("the window and wait policy builders", () => {
  it.each([
    ["hourWindow", mappers.hourWindow, "HourWindow"],
    ["dayWindow", mappers.dayWindow, "DayWindow"],
    ["weekWindow", mappers.weekWindow, "WeekWindow"],
    ["monthWindow", mappers.monthWindow, "MonthWindow"],
    ["quarterWindow", mappers.quarterWindow, "QuarterWindow"],
    ["yearWindow", mappers.yearWindow, "YearWindow"],
  ])("%s sends its class and the direction only when it is set", (_name, build, cls) => {
    expect(windowSent(build())).toEqual({ __type: `${M}window.${cls}`, __kwargs: {} });
    expect(windowSent(build({ direction: "forward" })).__kwargs).toEqual({ direction: "forward" });
    expect(windowSent(build({ direction: "backward" })).__kwargs).toEqual({
      direction: "backward",
    });
    expect(build()).toBeInstanceOf(Window);
  });

  it("sends the segments of a segment window as written", () => {
    expect(windowSent(mappers.segmentWindow(["eu", "us", "eu"]))).toEqual({
      __type: `${M}window.SegmentWindow`,
      __kwargs: { segments: ["eu", "us", "eu"] },
    });
  });

  it("sends the wait policies", () => {
    expect(policySent(mappers.waitForAll())).toEqual({
      __type: `${M}wait_policy.WaitForAll`,
      __kwargs: {},
    });
    expect(policySent(mappers.minimumCount(3)).__kwargs).toEqual({ n: 3 });
    expect(policySent(mappers.minimumCount(-1)).__kwargs).toEqual({ n: -1 });
    expect(mappers.waitForAll()).toBeInstanceOf(WaitPolicy);
  });
});

describe("what the builders refuse", () => {
  it.each([
    ["zero", 0],
    ["negative", -1],
    ["a fraction", 1.5],
    ["a string", "3"],
    ["NaN", Number.NaN],
  ])("rejects a maxDownstreamKeys that is %s", (_label, value) => {
    expect(() => mappers.identity({ maxDownstreamKeys: value as never })).toThrow(
      "mappers.identity() maxDownstreamKeys must be a positive integer",
    );
    expect(() => mappers.startOfDay({ maxDownstreamKeys: value as never })).toThrow(
      "mappers.startOfDay() maxDownstreamKeys must be a positive integer",
    );
  });

  it("checks maxDownstreamKeys on every kind of mapper", () => {
    const bad = { maxDownstreamKeys: 0 };
    const two = [mappers.identity(), mappers.identity()];

    expect(() => mappers.fixedKey("a", bad)).toThrow("maxDownstreamKeys");
    expect(() => mappers.allowedKey(["a"], bad)).toThrow("maxDownstreamKeys");
    expect(() => mappers.chain(two, bad)).toThrow("maxDownstreamKeys");
    expect(() => mappers.product(two, bad)).toThrow("maxDownstreamKeys");
    expect(() =>
      mappers.rollup({ upstream: mappers.startOfDay(), window: mappers.dayWindow(), ...bad }),
    ).toThrow("maxDownstreamKeys");
    expect(() =>
      mappers.fanOut({ upstream: mappers.startOfDay(), window: mappers.dayWindow(), ...bad }),
    ).toThrow("maxDownstreamKeys");
  });

  it.each([
    ["a string", "{}", "mappers.identity() takes an object, not a string"],
    ["an array", [], "takes an object, not an array"],
    ["an unknown key", { max: 1 }, 'Unknown option "max" for mappers.identity()'],
  ])("rejects options that are %s", (_label, options, message) => {
    expect(() => mappers.identity(options as never)).toThrow(message);
  });

  it("rejects an option another builder takes", () => {
    expect(() => mappers.identity({ timezone: "UTC" } as never)).toThrow(
      'Unknown option "timezone"',
    );
    expect(() =>
      mappers.chain([mappers.identity(), mappers.identity()], { delimiter: "|" } as never),
    ).toThrow('Unknown option "delimiter" for mappers.chain()');
    expect(() => mappers.dayWindow({ timezone: "UTC" } as never)).toThrow(
      'Unknown option "timezone" for mappers.dayWindow()',
    );
  });

  it.each([
    ["an empty string", ""],
    ["a number", 1],
    ["undefined", undefined],
  ])("rejects %s as a fixed key", (_label, key) => {
    expect(() => mappers.fixedKey(key as never)).toThrow(
      "mappers.fixedKey() downstreamKey must be a non-empty string",
    );
  });

  it("rejects allowed keys that are not an array of strings", () => {
    expect(() => mappers.allowedKey("eu" as never)).toThrow(
      "mappers.allowedKey() allowedKeys must be an array of strings, not a string",
    );
    expect(() => mappers.allowedKey(["eu", 1] as never)).toThrow(
      "allowedKeys[1] must be a string, not a number",
    );
  });

  it("rejects a blank timezone and a format that is not a string", () => {
    expect(() => mappers.startOfDay({ timezone: " " })).toThrow(
      'mappers.startOfDay() timezone must be a name such as "Europe/Amsterdam"',
    );
    expect(() => mappers.startOfWeek({ timezone: 1 as never })).toThrow(
      "mappers.startOfWeek() timezone must be a name",
    );
    expect(() => mappers.startOfHour({ inputFormat: 1 as never })).toThrow(
      "mappers.startOfHour() inputFormat must be a string, not 1",
    );
    expect(() => mappers.startOfMonth({ outputFormat: null as never })).toThrow(
      "mappers.startOfMonth() outputFormat must be a string, not null",
    );
  });

  it("needs two or more mappers for a chain and a product", () => {
    for (const [name, build] of [
      ["chain", mappers.chain],
      ["product", mappers.product],
    ] as const) {
      expect(() => build([])).toThrow(`mappers.${name}() needs two or more mappers, not 0`);
      expect(() => build([mappers.identity()])).toThrow("needs two or more mappers, not 1");
      expect(() => build("x" as never)).toThrow("needs an array of mappers, not a string");
    }
  });

  it("names the item that is not a mapper, and what it is", () => {
    expect(() => mappers.chain([mappers.identity(), "daily" as never])).toThrow(
      "mappers.chain() mappers[1] must be a partition mapper from the mappers module, not a string",
    );
    expect(() => mappers.product([mappers.dayWindow() as never, mappers.identity()])).toThrow(
      "mappers.product() mappers[0] must be a partition mapper from the mappers module, not a Window",
    );
    expect(() =>
      mappers.chain([{ __type: "x", __kwargs: {} } as never, mappers.identity()]),
    ).toThrow("not an object");
  });

  it("rejects an empty delimiter", () => {
    const two = [mappers.identity(), mappers.identity()];

    expect(() => mappers.product(two, { delimiter: "" })).toThrow(
      'mappers.product() delimiter must be a non-empty string, not ""',
    );
    expect(() => mappers.product(two, { delimiter: 1 as never })).toThrow("delimiter must be");
  });

  it("rejects a mapper, window or wait policy from another copy of the package", () => {
    const other = (name: string) => {
      const value = {};
      brand(value, name);
      return value;
    };

    expect(() => mappers.chain([other("PartitionMapper") as never, mappers.identity()])).toThrow(
      "mappers.chain() mappers[0] comes from a different copy of @apache-airflow/ts-sdk",
    );
    expect(() =>
      mappers.rollup({ upstream: mappers.startOfDay(), window: other("Window") as never }),
    ).toThrow("mappers.rollup() window comes from a different copy");
    expect(() =>
      mappers.rollup({
        upstream: mappers.startOfDay(),
        window: mappers.dayWindow(),
        waitPolicy: other("WaitPolicy") as never,
      }),
    ).toThrow("mappers.rollup() waitPolicy comes from a different copy");
  });

  it.each([
    ["upstream", { window: mappers.dayWindow() }],
    ["window", { upstream: mappers.startOfDay() }],
  ])("needs %s for a rollup and a fan-out", (name, options) => {
    expect(() => mappers.rollup(options as never)).toThrow(`mappers.rollup() needs ${name}`);
    expect(() => mappers.fanOut(options as never)).toThrow(`mappers.fanOut() needs ${name}`);
  });

  it("names what a rollup got in place of a window and a wait policy", () => {
    expect(() =>
      mappers.rollup({ upstream: mappers.startOfDay(), window: "day" as never }),
    ).toThrow("mappers.rollup() window must be a window such as dayWindow(), not a string");
    expect(() =>
      mappers.rollup({
        upstream: mappers.startOfDay(),
        window: mappers.dayWindow(),
        waitPolicy: 3 as never,
      }),
    ).toThrow("mappers.rollup() waitPolicy must be waitForAll() or minimumCount(), not a number");
    expect(() =>
      mappers.rollup({ upstream: mappers.dayWindow() as never, window: mappers.dayWindow() }),
    ).toThrow("mappers.rollup() upstream must be a partition mapper");
  });

  it.each([
    [
      "a date window with a text mapper",
      () => mappers.identity(),
      () => mappers.dayWindow(),
      "IdentityMapper reads text and DayWindow reads dates",
    ],
    [
      "a segment window with a date mapper",
      () => mappers.startOfDay(),
      () => mappers.segmentWindow(["a"]),
      "StartOfDayMapper reads dates and SegmentWindow reads text",
    ],
  ])("rejects %s in a rollup", (_label, upstream, window, reading) => {
    const [mapperReads, windowReads] = reading.split(" and ");
    const message = `mappers.rollup() upstream and window must read the key the same way, but ${mapperReads} and ${windowReads}`;

    expect(() => mappers.rollup({ upstream: upstream(), window: window() })).toThrow(message);
  });

  it("leaves the pairing of a mapper a plugin registers to Airflow", () => {
    const plugin = partitionMapperRef("my_plugin.mappers.Fiscal");

    expect(() => mappers.rollup({ upstream: plugin, window: mappers.dayWindow() })).not.toThrow();
    expect(() =>
      mappers.rollup({ upstream: plugin, window: mappers.segmentWindow(["a"]) }),
    ).not.toThrow();
  });

  it("pairs every date window with every startOf mapper, and text mappers with a segment window", () => {
    const dates = [
      mappers.startOfHour,
      mappers.startOfDay,
      mappers.startOfWeek,
      mappers.startOfMonth,
      mappers.startOfQuarter,
      mappers.startOfYear,
    ];
    const windows = [
      mappers.hourWindow,
      mappers.dayWindow,
      mappers.weekWindow,
      mappers.monthWindow,
      mappers.quarterWindow,
      mappers.yearWindow,
    ];
    for (const upstream of dates) {
      for (const window of windows) {
        expect(() => mappers.rollup({ upstream: upstream(), window: window() })).not.toThrow();
      }
    }
    const texts = [
      mappers.identity(),
      mappers.fixedKey("all"),
      mappers.allowedKey(["a"]),
      mappers.chain([mappers.identity(), mappers.identity()]),
      mappers.product([mappers.identity(), mappers.identity()]),
    ];
    for (const upstream of texts) {
      expect(() =>
        mappers.rollup({ upstream, window: mappers.segmentWindow(["a"]) }),
      ).not.toThrow();
      expect(() => mappers.rollup({ upstream, window: mappers.hourWindow() })).toThrow(
        "must read the key the same way",
      );
    }
  });

  it("needs a downstream mapper for a fan-out over an hour window or a segment window", () => {
    expect(() =>
      mappers.fanOut({ upstream: mappers.startOfDay(), window: mappers.hourWindow() }),
    ).toThrow(
      "mappers.fanOut() needs a downstream mapper for HourWindow, which has no default one",
    );
    expect(() =>
      mappers.fanOut({ upstream: mappers.identity(), window: mappers.segmentWindow(["a"]) }),
    ).toThrow("needs a downstream mapper for SegmentWindow");
    expect(() =>
      mappers.fanOut({
        upstream: mappers.startOfDay(),
        window: mappers.hourWindow(),
        downstream: mappers.startOfHour(),
      }),
    ).not.toThrow();
  });

  it.each([
    mappers.dayWindow,
    mappers.weekWindow,
    mappers.monthWindow,
    mappers.quarterWindow,
    mappers.yearWindow,
  ])("picks the downstream mapper of a fan-out over %o itself", (window) => {
    expect(() =>
      mappers.fanOut({ upstream: mappers.startOfDay(), window: window() }),
    ).not.toThrow();
  });

  it("rejects a direction that is neither forward nor backward", () => {
    expect(() => mappers.dayWindow({ direction: "sideways" as never })).toThrow(
      'mappers.dayWindow() direction must be "forward" or "backward", not "sideways"',
    );
    expect(() => mappers.yearWindow({ direction: 1 as never })).toThrow("direction must be");
  });

  it("needs at least one segment, and each a non-empty string", () => {
    expect(() => mappers.segmentWindow([])).toThrow(
      "mappers.segmentWindow() needs at least one segment",
    );
    expect(() => mappers.segmentWindow(["eu", ""])).toThrow("segments[1] cannot be empty");
    expect(() => mappers.segmentWindow(["eu", 2] as never)).toThrow(
      "segments[1] must be a string, not a number",
    );
    expect(() => mappers.segmentWindow("eu" as never)).toThrow(
      "segments must be an array of strings, not a string",
    );
  });

  it.each([
    ["zero", 0, "n cannot be 0"],
    ["a fraction", 1.5, "n must be an integer, not 1.5"],
    ["NaN", Number.NaN, "n must be an integer, not NaN"],
    ["a string", "2", 'n must be an integer, not "2"'],
  ])("rejects a minimum count of %s", (_label, n, message) => {
    expect(() => mappers.minimumCount(n as never)).toThrow(`mappers.minimumCount() ${message}`);
  });
});
