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
import { Asset, AssetAlias, readAssetExpression } from "../../src/sdk/assets.js";
import { Dag } from "../../src/sdk/dag.js";
import * as mappers from "../../src/sdk/mappers.js";
import { brand } from "../../src/sdk/brand.js";
import { partitionMapperRef, timetableRef } from "../../src/sdk/python.js";
import * as schedules from "../../src/sdk/schedules.js";
import { hasTimetableBrand, timetableParseForm, type Timetable } from "../../src/sdk/timetable.js";

const ASSET_TRIGGERED = "airflow.timetables.simple.AssetTriggeredTimetable";
const orders = () => new Asset({ name: "orders", uri: "s3://lake/orders", group: "sales" });
const customers = () => Asset.ref({ name: "customers" });

describe("schedules.asset", () => {
  it("sends the asset condition and no default the author did not set", () => {
    const timetable = schedules.asset(orders());

    expect(hasTimetableBrand(timetable)).toBe(true);
    expect(timetableParseForm(timetable)).toEqual({
      __type: ASSET_TRIGGERED,
      __kwargs: {
        assets: {
          __type: "asset",
          name: "orders",
          uri: "s3://lake/orders",
          group: "sales",
          extra: {},
        },
      },
    });
  });

  it("sends a condition as it is, nested", () => {
    const condition = orders().or(customers().and(new AssetAlias({ name: "exports" })));
    const form = timetableParseForm(schedules.asset(condition));

    expect(form.__kwargs["assets"]).toEqual(readAssetExpression(condition, "c").form);
    expect(form.__kwargs["assets"]).toMatchObject({ __type: "asset_any" });
  });

  it.each([true, false])("sends batchAssetEvents %s when the author sets it", (batch) => {
    const form = timetableParseForm(schedules.asset(orders(), { batchAssetEvents: batch }));

    expect(form.__kwargs["batch_asset_events"]).toBe(batch);
  });

  it("leaves batchAssetEvents out when the author passes undefined", () => {
    const form = timetableParseForm(schedules.asset(orders(), { batchAssetEvents: undefined }));

    expect(form.__kwargs).not.toHaveProperty("batch_asset_events");
  });

  it("accepts batchAssetEvents true for a condition that needs batching", () => {
    expect(() =>
      schedules.asset(orders().and(customers()), { batchAssetEvents: true }),
    ).not.toThrow();
    expect(() => schedules.asset(orders().and(customers()))).not.toThrow();
  });

  it("rejects batchAssetEvents false when an and joins several assets", () => {
    const message = "cannot set batchAssetEvents to false for a condition that combines assets";

    expect(() => schedules.asset(orders().and(customers()), { batchAssetEvents: false })).toThrow(
      message,
    );
    expect(() =>
      schedules.asset(orders().or(orders().and(customers())), { batchAssetEvents: false }),
    ).toThrow(message);
    expect(() =>
      schedules.asset(orders().or(customers()), { batchAssetEvents: false }),
    ).not.toThrow();
  });

  it.each([
    ["a string", "orders", "not a string"],
    ["undefined", undefined, "not undefined"],
    ["a plain object", { name: "orders" }, "not an object"],
  ])("rejects %s as the condition", (_label, condition, found) => {
    expect(() => schedules.asset(condition as never)).toThrow(
      "schedules.asset() condition must be an asset, an alias, a reference or a condition of " +
        `them, ${found}`,
    );
  });

  it.each([
    ["a string", "daily", "options must be an object, not a string"],
    ["an array", [], "options must be an object, not an array"],
    ["an unknown key", { batch: true }, 'Unknown option "batch" for schedules.asset()'],
    ["a non-boolean flag", { batchAssetEvents: "yes" }, "batchAssetEvents must be true or false"],
  ])("rejects options that are %s", (_label, options, message) => {
    expect(() => schedules.asset(orders(), options as never)).toThrow(message);
  });

  it("is what a Dag sends as its timetable", () => {
    const dag = new Dag("on_assets", { schedule: schedules.asset(orders().and(customers())) });
    dag.task("work", async () => undefined);
    const serialized = serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs");

    expect(serialized).toMatchObject({
      timetable: {
        __type: ASSET_TRIGGERED,
        __kwargs: {
          assets: { __type: "asset_all", objects: [{ name: "orders" }, { name: "customers" }] },
        },
      },
    });
  });

  it("keeps the condition it was built with, whatever the author does afterwards", () => {
    const form = timetableParseForm(schedules.asset(orders()));

    expect(Object.isFrozen(form.__kwargs["assets"])).toBe(true);
  });
});

const TRIGGER = "airflow.timetables.trigger.";
const INTERVAL = "airflow.timetables.interval.";
const SIMPLE = "airflow.timetables.simple.";

/** The class path and arguments a builder sends. */
const sent = (timetable: unknown) => timetableParseForm(timetable as Timetable);

describe("schedules.cron", () => {
  it("sends the expression and timezone, and no option the author left out", () => {
    expect(sent(schedules.cron("0 3 * * *", "Europe/Amsterdam"))).toEqual({
      __type: `${TRIGGER}CronTriggerTimetable`,
      __kwargs: { expression: "0 3 * * *", timezone: "Europe/Amsterdam" },
    });
  });

  it("sends the interval and runImmediately in Python's names", () => {
    expect(
      sent(schedules.cron("@daily", "UTC", { interval: 3600, runImmediately: 7200 })).__kwargs,
    ).toEqual({ expression: "@daily", timezone: "UTC", interval: 3600, run_immediately: 7200 });
  });

  it.each([true, false, 0])("sends runImmediately %s", (runImmediately) => {
    const { __kwargs } = sent(schedules.cron("0 3 * * *", "UTC", { runImmediately }));

    expect(__kwargs["run_immediately"]).toBe(runImmediately);
  });

  it("treats an option passed as undefined as left out", () => {
    const { __kwargs } = sent(
      schedules.cron("0 3 * * *", "UTC", { interval: undefined, runImmediately: undefined }),
    );

    expect(Object.keys(__kwargs)).toEqual(["expression", "timezone"]);
  });

  it.each(["0 3 * * *", "0 0 3 * * *", "@hourly", "@Daily", "*/5 * * * MON-FRI"])(
    "accepts the expression %s",
    (expression) => {
      expect(sent(schedules.cron(expression, "UTC")).__kwargs["expression"]).toBe(expression);
    },
  );

  it.each([
    ["prose", "every tuesday", '"every tuesday"'],
    ["too few fields", "0 3 * *", '"0 3 * *"'],
    ["an empty string", "", '""'],
    ["a number", 3, "a number"],
    ["undefined", undefined, "undefined"],
  ])("rejects %s as the expression", (_label, expression, found) => {
    expect(() => schedules.cron(expression as never, "UTC")).toThrow(
      `schedules.cron() expression must be a cron expression or a preset such as "@daily", not ${found}`,
    );
  });

  it("points at once() and continuous() for the presets that are not cron expressions", () => {
    expect(() => schedules.cron("@once", "UTC")).toThrow("use schedules.once()");
    expect(() => schedules.cron("@continuous", "UTC")).toThrow("use schedules.continuous()");
  });

  it.each([
    ["an empty string", "", '""'],
    ["blank", "  ", '"  "'],
    ["a number", 2, "a number"],
    ["undefined", undefined, "undefined"],
  ])("rejects %s as the timezone", (_label, timezone, found) => {
    expect(() => schedules.cron("0 3 * * *", timezone as never)).toThrow(
      `schedules.cron() timezone must be a name such as "Europe/Amsterdam", not ${found}`,
    );
  });

  it.each([
    ["a negative interval", { interval: -1 }, "interval cannot be negative"],
    ["a string interval", { interval: "1h" }, "interval must be a finite number of seconds"],
    ["an infinite interval", { interval: Infinity }, "interval must be a finite number"],
    ["a text runImmediately", { runImmediately: "yes" }, "runImmediately must be true, false"],
    ["a negative runImmediately", { runImmediately: -1 }, "runImmediately must be true, false"],
    ["a NaN runImmediately", { runImmediately: NaN }, "runImmediately must be true, false"],
    ["an unknown option", { catchup: true }, 'Unknown option "catchup" for schedules.cron()'],
    ["options that are an array", [], "options must be an object, not an array"],
    ["options that are null", null, "options must be an object, not null"],
  ])("rejects %s", (_label, options, message) => {
    expect(() => schedules.cron("0 3 * * *", "UTC", options as never)).toThrow(message);
  });
});

describe("schedules.cronDataInterval", () => {
  it("sends the expression and timezone", () => {
    expect(sent(schedules.cronDataInterval("@daily", "UTC"))).toEqual({
      __type: `${INTERVAL}CronDataIntervalTimetable`,
      __kwargs: { expression: "@daily", timezone: "UTC" },
    });
  });

  it("checks the expression and the timezone", () => {
    expect(() => schedules.cronDataInterval("@once", "UTC")).toThrow(
      "schedules.cronDataInterval() expression must be a cron expression",
    );
    expect(() => schedules.cronDataInterval("@daily", "")).toThrow(
      "schedules.cronDataInterval() timezone must be a name",
    );
  });
});

describe("schedules.multipleCron", () => {
  it("sends the expressions as crons", () => {
    expect(
      sent(
        schedules.multipleCron(["0 3 * * 1-5", "0 9 * * 6"], "UTC", {
          interval: 600,
          runImmediately: true,
        }),
      ),
    ).toEqual({
      __type: `${TRIGGER}MultipleCronTriggerTimetable`,
      __kwargs: {
        crons: ["0 3 * * 1-5", "0 9 * * 6"],
        timezone: "UTC",
        interval: 600,
        run_immediately: true,
      },
    });
  });

  it("keeps its own copy of the expressions", () => {
    const expressions = ["0 3 * * *"];
    const timetable = schedules.multipleCron(expressions, "UTC");

    expressions.push("0 4 * * *");

    expect(sent(timetable).__kwargs["crons"]).toEqual(["0 3 * * *"]);
  });

  it.each([
    ["an empty array", [], "needs an array of at least one cron expression, not an array"],
    ["a string", "0 3 * * *", "needs an array of at least one cron expression, not a string"],
  ])("rejects %s", (_label, expressions, message) => {
    expect(() => schedules.multipleCron(expressions as never, "UTC")).toThrow(message);
  });

  it("names the index of an expression that is not one", () => {
    expect(() => schedules.multipleCron(["0 3 * * *", "tuesday"], "UTC")).toThrow(
      'schedules.multipleCron() expressions[1] must be a cron expression or a preset such as "@daily", not "tuesday"',
    );
  });
});

describe("schedules.cronPartition", () => {
  it("sends the expression as cron, as Python's class names it", () => {
    expect(
      sent(
        schedules.cronPartition("0 0 * * *", "UTC", {
          runOffset: -1,
          runImmediately: false,
          keyFormat: "%Y-%m-%d",
        }),
      ),
    ).toEqual({
      __type: `${TRIGGER}CronPartitionTimetable`,
      __kwargs: {
        cron: "0 0 * * *",
        timezone: "UTC",
        run_offset: -1,
        run_immediately: false,
        key_format: "%Y-%m-%d",
      },
    });
  });

  it("sends only what the author set", () => {
    expect(sent(schedules.cronPartition("0 * * * *", "UTC")).__kwargs).toEqual({
      cron: "0 * * * *",
      timezone: "UTC",
    });
    expect(sent(schedules.cronPartition("0 * * * *", "UTC", { runOffset: 0 })).__kwargs).toEqual({
      cron: "0 * * * *",
      timezone: "UTC",
      run_offset: 0,
    });
  });

  it.each([
    ["a fraction", { runOffset: 1.5 }, "runOffset must be an integer, not 1.5"],
    ["a string", { runOffset: "1" }, "runOffset must be an integer, not a string"],
    ["a number as the key format", { keyFormat: 3 }, "keyFormat must be a string, not a number"],
  ])("rejects %s", (_label, options, message) => {
    expect(() => schedules.cronPartition("0 * * * *", "UTC", options as never)).toThrow(message);
  });
});

describe("schedules.delta and schedules.deltaDataInterval", () => {
  it("sends the duration in seconds", () => {
    expect(sent(schedules.delta(6 * 3600, { interval: 3600 }))).toEqual({
      __type: `${TRIGGER}DeltaTriggerTimetable`,
      __kwargs: { delta: 21600, interval: 3600 },
    });
    expect(sent(schedules.deltaDataInterval(86400))).toEqual({
      __type: `${INTERVAL}DeltaDataIntervalTimetable`,
      __kwargs: { delta: 86400 },
    });
  });

  it.each([0, -60, NaN, Infinity, "1h"])("rejects the duration %s", (seconds) => {
    expect(() => schedules.delta(seconds as never)).toThrow("schedules.delta() duration must be");
    expect(() => schedules.deltaDataInterval(seconds as never)).toThrow(
      "schedules.deltaDataInterval() duration must be",
    );
  });

  it("rejects a negative interval", () => {
    expect(() => schedules.delta(60, { interval: -1 })).toThrow("interval cannot be negative");
  });
});

describe("schedules.events", () => {
  it("sends the dates as ISO strings, oldest first", () => {
    const form = sent(
      schedules.events(
        [new Date("2026-12-24T00:00:00Z"), "2026-12-31T00:00:00+01:00", "2026-01-05T10:30:00Z"],
        { restrictToEvents: true, description: "Holidays" },
      ),
    );

    expect(form).toEqual({
      __type: "airflow.timetables.events.EventsTimetable",
      __kwargs: {
        event_dates: [
          "2026-01-05T10:30:00Z",
          "2026-12-24T00:00:00.000Z",
          "2026-12-31T00:00:00+01:00",
        ],
        restrict_to_events: true,
        description: "Holidays",
      },
    });
  });

  it("orders by the instant, not by the text", () => {
    // 2026-12-31T00:00+01:00 is 23:00Z on the 30th, before the Date at 23:30Z.
    const form = sent(
      schedules.events([new Date("2026-12-30T23:30:00Z"), "2026-12-31T00:00:00+01:00"]),
    );

    expect(form.__kwargs["event_dates"]).toEqual([
      "2026-12-31T00:00:00+01:00",
      "2026-12-30T23:30:00.000Z",
    ]);
  });

  it("keeps the order of dates at the same instant", () => {
    const form = sent(schedules.events(["2026-12-31T00:00:00+01:00", "2026-12-30T23:00:00Z"]));

    expect(form.__kwargs["event_dates"]).toEqual([
      "2026-12-31T00:00:00+01:00",
      "2026-12-30T23:00:00Z",
    ]);
  });

  it("leaves the caller's array in the order it was given", () => {
    const dates = ["2026-12-31T00:00:00Z", "2026-01-01T00:00:00Z"];

    schedules.events(dates);

    expect(dates).toEqual(["2026-12-31T00:00:00Z", "2026-01-01T00:00:00Z"]);
  });

  it("sends an empty list of dates and no option the author left out", () => {
    expect(sent(schedules.events([])).__kwargs).toEqual({ event_dates: [] });
  });

  it.each([
    "2026-12-31T00:00:00Z",
    "2026-12-31T00:00:00+01:00",
    "2026-12-31T00:00:00-05:30",
    "2026-12-31T00:00:00.5Z",
    "2026-12-31T00:00:00.123456+00:00",
    "2026-12-31T00:00Z",
  ])("accepts the string %s", (date) => {
    expect(sent(schedules.events([date])).__kwargs["event_dates"]).toEqual([date]);
  });

  it.each([
    ["no offset", "2026-12-31T00:00:00"],
    ["a date only", "2026-12-31"],
    ["a space for the T", "2026-12-31 00:00:00Z"],
    ["a day that does not exist", "2026-02-30T00:00:00Z"],
    ["a month that does not exist", "2026-13-01T00:00:00Z"],
    ["the hour 24", "2026-12-31T24:00:00Z"],
    ["an offset of a day", "2026-12-31T00:00:00+24:00"],
    ["prose", "next tuesday"],
    ["year 0", "0000-01-01T00:00:00Z"],
  ])("rejects a string with %s", (_label, date) => {
    expect(() => schedules.events([date])).toThrow(
      `schedules.events() dates[0] must be an ISO 8601 date and time with an offset, such as ` +
        `"2026-12-31T00:00:00+01:00" or "2026-12-31T00:00:00Z", not ${JSON.stringify(date)}`,
    );
  });

  it.each([
    ["an invalid Date", new Date("nope")],
    ["a Date past the year 9999", new Date(Date.UTC(10_000, 0, 1))],
  ])("rejects %s", (_label, date) => {
    expect(() => schedules.events(["2026-12-31T00:00:00Z", date])).toThrow(
      "schedules.events() dates[1] is a Date Python cannot hold",
    );
  });

  it.each([
    ["a number", 1_798_675_200_000, "a number"],
    ["null", null, "null"],
  ])("rejects %s as a date", (_label, date, found) => {
    expect(() => schedules.events([date as never])).toThrow(
      `schedules.events() dates[0] must be a Date or an ISO 8601 string with an offset, not ${found}`,
    );
  });

  it("rejects dates that are not an array", () => {
    expect(() => schedules.events("2026-12-31T00:00:00Z" as never)).toThrow(
      "schedules.events() needs an array of dates, not a string",
    );
  });

  it.each([
    [
      "a text restrictToEvents",
      { restrictToEvents: "yes" },
      "restrictToEvents must be true or false",
    ],
    ["a number description", { description: 3 }, "description must be a string, not a number"],
    ["presorted, which the SDK does itself", { presorted: true }, 'Unknown option "presorted"'],
  ])("rejects %s", (_label, options, message) => {
    expect(() => schedules.events([], options as never)).toThrow(message);
  });
});

describe("the schedules with no argument", () => {
  it.each([
    ["once", schedules.once, `${SIMPLE}OnceTimetable`],
    ["continuous", schedules.continuous, `${SIMPLE}ContinuousTimetable`],
    ["none", schedules.none, `${SIMPLE}NullTimetable`],
    ["partitionedAtRuntime", schedules.partitionedAtRuntime, `${SIMPLE}PartitionedAtRuntime`],
  ])("%s sends its class and no arguments", (_name, build, path) => {
    const timetable = build();

    expect(hasTimetableBrand(timetable)).toBe(true);
    expect(sent(timetable)).toEqual({ __type: path, __kwargs: {} });
  });
});

describe("schedules.assetOrTime and schedules.assetAndTime", () => {
  const nightly = () => schedules.cron("0 3 * * *", "UTC");
  const nightlyForm = {
    __type: `${TRIGGER}CronTriggerTimetable`,
    __kwargs: { expression: "0 3 * * *", timezone: "UTC" },
  };

  it("sends the condition and the time-based timetable it wraps", () => {
    const form = sent(schedules.assetOrTime(orders(), nightly(), { batchAssetEvents: false }));

    expect(form).toEqual({
      __type: "airflow.timetables.assets.AssetOrTimeSchedule",
      __kwargs: {
        assets: readAssetExpression(orders(), "o").form,
        timetable: nightlyForm,
        batch_asset_events: false,
      },
    });
  });

  it("leaves batch_asset_events out of assetOrTime unless the author sets it", () => {
    expect(sent(schedules.assetOrTime(orders(), nightly())).__kwargs).not.toHaveProperty(
      "batch_asset_events",
    );
  });

  it("sends assetAndTime with no batch_asset_events, which its Python class lacks", () => {
    expect(sent(schedules.assetAndTime(orders().and(customers()), nightly()))).toEqual({
      __type: "airflow.timetables.assets.AssetAndTimeSchedule",
      __kwargs: {
        assets: readAssetExpression(orders().and(customers()), "o").form,
        timetable: nightlyForm,
      },
    });
  });

  it("wraps a timetable of any built-in or reference kind", () => {
    for (const inner of [schedules.once(), schedules.events([]), timetableRef("plugin.Workday")]) {
      expect(sent(schedules.assetOrTime(orders(), inner)).__kwargs["timetable"]).toEqual({
        ...sent(inner),
      });
    }
  });

  it("keeps the timetable it was given, whatever happens to the original", () => {
    const form = sent(schedules.assetOrTime(orders(), nightly()));

    expect(Object.isFrozen(form.__kwargs["timetable"])).toBe(true);
  });

  it("rejects batchAssetEvents false for a condition that needs batching", () => {
    expect(() =>
      schedules.assetOrTime(orders().and(customers()), nightly(), { batchAssetEvents: false }),
    ).toThrow("schedules.assetOrTime() cannot set batchAssetEvents to false");
    expect(() =>
      schedules.assetOrTime(orders().and(customers()), nightly(), { batchAssetEvents: true }),
    ).not.toThrow();
  });

  it("rejects schedules.none(), which never schedules a run", () => {
    expect(() => schedules.assetOrTime(orders(), schedules.none())).toThrow(
      "schedules.assetOrTime() timetable cannot be schedules.none()",
    );
    expect(() => schedules.assetAndTime(orders(), schedules.none())).toThrow(
      "schedules.assetAndTime() timetable cannot be schedules.none()",
    );
  });

  it("rejects a timetable that already takes assets", () => {
    for (const inner of [
      schedules.asset(customers()),
      schedules.assetOrTime(customers(), nightly()),
      schedules.assetAndTime(customers(), nightly()),
    ]) {
      expect(() => schedules.assetOrTime(orders(), inner)).toThrow(
        "timetable cannot take assets, as it already waits on them",
      );
    }
  });

  it.each([
    [
      "a cron string",
      "0 3 * * *",
      '"0 3 * * *"; for a cron expression, use schedules.cron() or cronDataInterval()',
    ],
    ["undefined", undefined, "undefined"],
    ["a plain object", { __type: "x", __kwargs: {} }, "an object"],
  ])("rejects %s as the timetable", (_label, timetable, found) => {
    expect(() => schedules.assetOrTime(orders(), timetable as never)).toThrow(
      "schedules.assetOrTime() timetable must be a schedule built with schedules or " +
        `timetableRef(), not ${found}`,
    );
  });

  it("checks the condition with the name of the builder", () => {
    expect(() => schedules.assetAndTime("orders" as never, nightly())).toThrow(
      "schedules.assetAndTime() condition must be an asset",
    );
  });

  it("is what a Dag sends as its timetable", () => {
    const dag = new Dag("or_time", {
      schedule: schedules.assetOrTime(orders(), nightly()),
    });
    dag.task("work", async () => undefined);
    const serialized = serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs");

    expect(serialized).toMatchObject({
      timetable: {
        __type: "airflow.timetables.assets.AssetOrTimeSchedule",
        __kwargs: { timetable: nightlyForm },
      },
    });
  });
});

describe("schedules.partitionedAsset", () => {
  const PARTITIONED = "airflow.timetables.simple.PartitionedAssetTimetable";
  const MAPPER = "airflow.partition_mappers.";
  const day = () => mappers.startOfDay({ inputFormat: "%Y-%m-%dT%H", outputFormat: "%Y-%m-%d" });
  const dayForm = {
    __type: `${MAPPER}temporal.StartOfDayMapper`,
    __kwargs: { input_format: "%Y-%m-%dT%H", output_format: "%Y-%m-%d" },
  };
  const rollup = () =>
    mappers.rollup({ upstream: mappers.startOfDay(), window: mappers.dayWindow() });

  it("sends the condition alone when the author gives no mapper", () => {
    expect(sent(schedules.partitionedAsset(orders()))).toEqual({
      __type: PARTITIONED,
      __kwargs: { assets: readAssetExpression(orders(), "o").form },
    });
  });

  it("sends the default mapper and a mapper for each asset as pairs of the asset and the mapper", () => {
    const refs = Asset.ref({ uri: "s3://lake/raw" });
    const form = sent(
      schedules.partitionedAsset(orders().and(customers()), {
        defaultMapper: day(),
        mappers: [
          [customers(), mappers.identity()],
          [refs, mappers.fixedKey("all")],
        ],
        batchAssetEvents: true,
      }),
    );

    expect(form).toEqual({
      __type: PARTITIONED,
      __kwargs: {
        assets: readAssetExpression(orders().and(customers()), "o").form,
        default_mapper: dayForm,
        mappers: [
          [
            readAssetExpression(customers(), "c").form,
            { __type: `${MAPPER}identity.IdentityMapper`, __kwargs: {} },
          ],
          [
            readAssetExpression(refs, "r").form,
            { __type: `${MAPPER}fixed_key.FixedKeyMapper`, __kwargs: { downstream_key: "all" } },
          ],
        ],
        batch_asset_events: true,
      },
    });
  });

  it("takes a mapper a plugin registers as the default and per asset", () => {
    const fiscal = partitionMapperRef("my_plugin.mappers.Fiscal", { start_month: 4 });
    const form = sent(
      schedules.partitionedAsset(orders(), {
        defaultMapper: fiscal,
        mappers: [[orders(), fiscal]],
      }),
    );

    expect(form.__kwargs["default_mapper"]).toEqual({
      __type: "my_plugin.mappers.Fiscal",
      __kwargs: { start_month: 4 },
    });
    expect(form.__kwargs["mappers"]).toHaveLength(1);
  });

  it("leaves out an option the author did not set or passed as undefined", () => {
    const form = sent(
      schedules.partitionedAsset(orders(), {
        defaultMapper: undefined,
        mappers: undefined,
        batchAssetEvents: undefined,
      }),
    );

    expect(Object.keys(form.__kwargs)).toEqual(["assets"]);
  });

  it("sends an empty list of mappers as the author wrote it", () => {
    expect(sent(schedules.partitionedAsset(orders(), { mappers: [] })).__kwargs["mappers"]).toEqual(
      [],
    );
  });

  it("is what a Dag sends as its timetable, and nests in no other timetable", () => {
    const dag = new Dag("partitioned", {
      schedule: schedules.partitionedAsset(orders(), { defaultMapper: day() }),
    });
    dag.task("work", async () => undefined);

    expect(serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs")).toMatchObject({
      timetable: { __type: PARTITIONED, __kwargs: { default_mapper: dayForm } },
    });
    expect(() => schedules.assetOrTime(orders(), schedules.partitionedAsset(customers()))).toThrow(
      "timetable cannot take assets, as it already waits on them",
    );
  });

  it("keeps the mappers it was given frozen", () => {
    const form = sent(schedules.partitionedAsset(orders(), { defaultMapper: day() }));

    expect(Object.isFrozen(form.__kwargs["default_mapper"])).toBe(true);
  });

  it("rejects batchAssetEvents false for a condition that needs batching", () => {
    expect(() =>
      schedules.partitionedAsset(orders().and(customers()), { batchAssetEvents: false }),
    ).toThrow("schedules.partitionedAsset() cannot set batchAssetEvents to false for a condition");
    expect(() =>
      schedules.partitionedAsset(orders().and(customers()), { batchAssetEvents: true }),
    ).not.toThrow();
  });

  it.each([
    ["as the default mapper", { defaultMapper: rollup() }],
    ["for one asset", { mappers: [[orders(), rollup()]] }],
  ])("rejects batchAssetEvents false when a rollup is %s", (_label, options) => {
    expect(() =>
      schedules.partitionedAsset(orders(), { ...options, batchAssetEvents: false } as never),
    ).toThrow("cannot set batchAssetEvents to false for a rollup mapper");
    expect(() =>
      schedules.partitionedAsset(orders(), { ...options, batchAssetEvents: true } as never),
    ).not.toThrow();
    expect(() => schedules.partitionedAsset(orders(), options as never)).not.toThrow();
  });

  it("takes batchAssetEvents false when the rollup is only nested in another mapper, as Airflow does", () => {
    const nested = mappers.chain([rollup(), mappers.identity()]);

    expect(() =>
      schedules.partitionedAsset(orders(), { defaultMapper: nested, batchAssetEvents: false }),
    ).not.toThrow();
    expect(() =>
      schedules.partitionedAsset(orders(), {
        defaultMapper: mappers.startOfDay(),
        batchAssetEvents: false,
      }),
    ).not.toThrow();
  });

  it("rejects an alias or a condition as the asset of a mapper", () => {
    expect(() =>
      schedules.partitionedAsset(orders(), {
        mappers: [
          [orders(), mappers.identity()],
          [new AssetAlias({ name: "exports" }), day()],
        ],
      }),
    ).toThrow(
      "schedules.partitionedAsset() mappers[1] asset cannot be an alias, as Airflow does not partition",
    );
    expect(() =>
      schedules.partitionedAsset(orders(), {
        mappers: [[orders().and(customers()) as never, day()]],
      }),
    ).toThrow("mappers[0] asset must be an asset or a reference, not a condition of them");
  });

  it.each([
    ["a string", "orders", "must be an array of [asset, mapper] pairs, not a string"],
    ["an object", {}, "must be an array of [asset, mapper] pairs, not an object"],
  ])("rejects %s as the list of mappers", (_label, value, message) => {
    expect(() => schedules.partitionedAsset(orders(), { mappers: value as never })).toThrow(
      `schedules.partitionedAsset() mappers ${message}`,
    );
  });

  it.each([
    ["an asset alone", () => orders(), "not an asset"],
    ["a triple", () => [orders(), day(), day()], "not an array"],
    ["a single item", () => [orders()], "not an array"],
  ])("rejects %s as a pair", (_label, pair, _found) => {
    expect(() => schedules.partitionedAsset(orders(), { mappers: [pair() as never] })).toThrow(
      "schedules.partitionedAsset() mappers[0] must be an [asset, mapper] pair",
    );
  });

  it("names the asset or the mapper of a pair that is not one", () => {
    expect(() =>
      schedules.partitionedAsset(orders(), { mappers: [["orders", day()] as never] }),
    ).toThrow("mappers[0] asset must be an asset, an alias, a reference or a condition of them");
    expect(() =>
      schedules.partitionedAsset(orders(), { mappers: [[orders(), "daily"] as never] }),
    ).toThrow("mappers[0] mapper must be a partition mapper from the mappers module, not a string");
    expect(() =>
      schedules.partitionedAsset(orders(), { defaultMapper: mappers.dayWindow() as never }),
    ).toThrow("schedules.partitionedAsset() defaultMapper must be a partition mapper");
  });

  it("rejects a mapper from another copy of the package", () => {
    const other = {};
    brand(other, "PartitionMapper");

    expect(() => schedules.partitionedAsset(orders(), { defaultMapper: other as never })).toThrow(
      "defaultMapper comes from a different copy of @apache-airflow/ts-sdk",
    );
  });

  it.each([
    ["a string", "daily", "options must be an object, not a string"],
    [
      "an unknown key",
      { mapper: day() },
      'Unknown option "mapper" for schedules.partitionedAsset()',
    ],
    ["a non-boolean flag", { batchAssetEvents: 1 }, "batchAssetEvents must be true or false"],
  ])("rejects options that are %s", (_label, options, message) => {
    expect(() => schedules.partitionedAsset(orders(), options as never)).toThrow(message);
  });

  it("checks the condition with the name of the builder", () => {
    expect(() => schedules.partitionedAsset("orders" as never)).toThrow(
      "schedules.partitionedAsset() condition must be an asset",
    );
  });
});

describe("the schedule of a Dag built with a schedules builder", () => {
  it("is written as the class path and arguments of the builder", () => {
    const dag = new Dag("amsterdam", {
      schedule: schedules.cron("0 3 * * *", "Europe/Amsterdam", { interval: 3600 }),
    });
    dag.task("work", async () => undefined);

    expect(serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs")).toMatchObject({
      timetable: {
        __type: `${TRIGGER}CronTriggerTimetable`,
        __kwargs: { expression: "0 3 * * *", timezone: "Europe/Amsterdam", interval: 3600 },
      },
    });
  });
});
