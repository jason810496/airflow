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

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

import { serializeDag } from "../../src/coordinator/serde.js";
import {
  Asset,
  AssetAlias,
  AssetWatcher,
  readAssetExpression,
  type AssetWatcherOptions,
} from "../../src/sdk/assets.js";
import { brand } from "../../src/sdk/brand.js";
import { Dag } from "../../src/sdk/dag.js";
import {
  hasPartitionMapperBrand,
  partitionMapperParseForm,
} from "../../src/sdk/partition-mapper.js";
import {
  partitionMapperRef,
  retryPolicyRef,
  timetableRef,
  triggerRef,
} from "../../src/sdk/python.js";
import { timedelta } from "../../src/sdk/python-kwargs.js";
import { PythonRetryPolicyRef, pythonRetryPolicyForm } from "../../src/sdk/retry-policy-ref.js";
import { asset } from "../../src/sdk/schedules.js";
import { hasTimetableBrand, timetableParseForm } from "../../src/sdk/timetable.js";
import { readTriggerRef } from "../../src/sdk/trigger-ref.js";

type Json = Record<string, unknown>;

interface GoldenTrigger {
  readonly name: string;
  readonly python: string;
  readonly trigger: Json;
}

// What Python's encode_trigger writes for each case, from tests/fixtures/python-kwargs.json.
const GOLDEN = JSON.parse(
  readFileSync(fileURLToPath(new URL("../fixtures/python-kwargs.json", import.meta.url)), "utf8"),
) as { triggers: GoldenTrigger[] };

const WORKDAY = "my_plugin.timetables.Workday";
const FILE_DELETE = "airflow.providers.standard.triggers.file.FileDeleteTrigger";
const formOf = (value: unknown) => readAssetExpression(value, "value").form;
const watcher = (name = "incoming", path = "my_plugin.triggers.Incoming") =>
  new AssetWatcher({ name, trigger: triggerRef(path, { poke_interval: 2 }) });
const foreign = (name: string) => {
  const value = Object.create(null) as object;
  brand(value, name);
  return value;
};

const TRIGGER_BUILDERS: Record<string, () => ReturnType<typeof triggerRef>> = {
  "trigger with arguments and a queue": () =>
    triggerRef(
      FILE_DELETE,
      { filepath: "/tmp/airflow-assets/incoming.csv", poke_interval: 2 },
      { queue: "default" },
    ),
  "trigger without a queue": () =>
    triggerRef("my_plugin.triggers.OrdersQueueTrigger", {
      queue_name: "orders",
      wait: timedelta({ seconds: 30 }),
      tags: ["a", "b"],
    }),
  "trigger without arguments": () => triggerRef("my_plugin.triggers.NoArguments"),
};

describe("timetableRef", () => {
  it("sends the class path and its arguments as the parse form of a timetable", () => {
    const timetable = timetableRef(WORKDAY, {
      holidays: "us",
      grace: timedelta({ hours: 1 }),
      since: new Date("2026-12-01T08:30:00Z"),
    });

    expect(hasTimetableBrand(timetable)).toBe(true);
    expect(timetableParseForm(timetable)).toEqual({
      __type: WORKDAY,
      __kwargs: {
        holidays: "us",
        grace: { __type: "timedelta", __var: 3600 },
        since: { __type: "datetime", __var: 1_796_113_800 },
      },
    });
  });

  it("sends no arguments as an empty map", () => {
    expect(timetableParseForm(timetableRef(WORKDAY)).__kwargs).toEqual({});
    expect(timetableParseForm(timetableRef(WORKDAY, {})).__kwargs).toEqual({});
  });

  it("keeps the arguments it was given, whatever the author does afterwards", () => {
    const calendars = ["us"];
    const timetable = timetableRef(WORKDAY, { calendars });

    calendars.push("nl");

    expect(timetableParseForm(timetable).__kwargs).toEqual({ calendars: ["us"] });
    expect(Object.isFrozen(timetableParseForm(timetable).__kwargs)).toBe(true);
  });

  it("is what a Dag sends as its timetable", () => {
    const dag = new Dag("workday_report", {
      schedule: timetableRef(WORKDAY, { holidays: "us", grace: timedelta({ hours: 1 }) }),
    });
    dag.task("work", async () => undefined);

    expect(serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs")).toMatchObject({
      timetable: {
        __type: WORKDAY,
        __kwargs: { holidays: "us", grace: { __type: "timedelta", __var: 3600 } },
      },
    });
  });

  it.each([
    ["no path", undefined, "timetableRef() needs the import path of a Python class"],
    ["a bare name", "Workday", 'not "Workday"'],
    ["an empty path", "", 'not ""'],
  ])("rejects %s", (_label, path, message) => {
    expect(() => timetableRef(path as never)).toThrow(message);
  });

  it.each([
    "airflow.timetables.trigger.CronTriggerTimetable",
    "airflow.timetables.interval.DeltaDataIntervalTimetable",
    "airflow.timetables.events.EventsTimetable",
    "airflow.timetables.simple.OnceTimetable",
  ])("rejects %s, which core reads in another form and a builder writes", (path) => {
    expect(() => timetableRef(path, { interval: timedelta({ hours: 1 }) })).toThrow(
      `timetableRef() takes a class that a plugin registers, not "${path}"`,
    );
  });

  it("takes a plugin class whose path only looks like one of Airflow's", () => {
    for (const path of ["airflow_extras.timetables.Workday", "airflow.timetables_extra.Workday"]) {
      expect(timetableParseForm(timetableRef(path)).__type).toBe(path);
    }
  });

  it("names the reference when an argument is not one Python has", () => {
    expect(() => timetableRef(WORKDAY, { when: undefined } as never)).toThrow(
      "timetableRef() argument when holds undefined, which a Python reference cannot take",
    );
    expect(() => timetableRef(WORKDAY, "us" as never)).toThrow(
      "timetableRef() arguments must be an object, not a string",
    );
  });

  it("takes an asset as an argument, as Python's timetables do", () => {
    const orders = new Asset({ name: "orders", uri: "file:///tmp/orders" });
    const form = timetableParseForm(timetableRef("my_plugin.timetables.OnAsset", { orders }));

    expect(form.__kwargs["orders"]).toEqual(formOf(orders));
  });

  it("rejects an asset with watchers, which Python's references refuse too", () => {
    const watched = new Asset({ name: "orders", watchers: [watcher()] });

    expect(() => timetableRef(WORKDAY, { asset: watched })).toThrow(
      "timetableRef() argument asset is an asset with watchers",
    );
    expect(() =>
      timetableRef(WORKDAY, { assets: [new AssetAlias({ name: "a" }).or(watched)] }),
    ).toThrow("timetableRef() argument assets[0] is an asset with watchers");
  });
});

describe("partitionMapperRef", () => {
  it("sends the class path and its arguments as the parse form of a partition mapper", () => {
    const mapper = partitionMapperRef("my_plugin.mappers.FiscalQuarter", {
      start_month: 4,
      names: ["q1", "q2"],
    });

    expect(hasPartitionMapperBrand(mapper)).toBe(true);
    expect(hasTimetableBrand(mapper)).toBe(false);
    expect(partitionMapperParseForm(mapper)).toEqual({
      __type: "my_plugin.mappers.FiscalQuarter",
      __kwargs: { start_month: 4, names: ["q1", "q2"] },
    });
  });

  it("sends no arguments as an empty map and keeps its arguments frozen", () => {
    const mapper = partitionMapperRef("my_plugin.mappers.Identity");

    expect(partitionMapperParseForm(mapper).__kwargs).toEqual({});
    expect(Object.isFrozen(partitionMapperParseForm(mapper))).toBe(true);
  });

  it.each([
    "airflow.partition_mappers.temporal.StartOfDayMapper",
    "airflow.partition_mappers.chain.ChainMapper",
    "airflow.partition_mappers.fixed_key.FixedKeyMapper",
  ])("rejects %s, which core reads in another form and a builder writes", (path) => {
    expect(() => partitionMapperRef(path, { timezone: "UTC" })).toThrow(
      `partitionMapperRef() takes a class that a plugin registers, not "${path}"`,
    );
  });

  it("takes a plugin class whose path only looks like one of Airflow's", () => {
    const path = "airflow_extras.partition_mappers.Fiscal";

    expect(partitionMapperParseForm(partitionMapperRef(path)).__type).toBe(path);
  });

  it("rejects a bad path or argument, naming the reference", () => {
    expect(() => partitionMapperRef("FiscalQuarter")).toThrow(
      "partitionMapperRef() needs the import path of a Python class",
    );
    expect(() => partitionMapperRef("a.B", { n: NaN })).toThrow(
      "partitionMapperRef() argument n holds NaN",
    );
  });
});

describe("triggerRef", () => {
  it("has a case for each Python trigger", () => {
    expect(GOLDEN.triggers.map((t) => t.name)).toEqual(Object.keys(TRIGGER_BUILDERS));
  });

  it.each(GOLDEN.triggers.map((t) => [t.name, t] as const))(
    "sends %s as Python does",
    (name, golden) => {
      expect(readTriggerRef(TRIGGER_BUILDERS[name]!(), "trigger")).toEqual(golden.trigger);
    },
  );

  it("leaves the queue out unless the author sets it", () => {
    expect(readTriggerRef(triggerRef("a.B"), "trigger")).not.toHaveProperty("queue");
    expect(readTriggerRef(triggerRef("a.B", {}, {}), "trigger")).not.toHaveProperty("queue");
    expect(
      readTriggerRef(triggerRef("a.B", {}, { queue: undefined }), "trigger"),
    ).not.toHaveProperty("queue");
    expect(readTriggerRef(triggerRef("a.B", {}, { queue: "fast" }), "trigger").queue).toBe("fast");
  });

  it("keeps its own frozen copy of the arguments", () => {
    const paths = ["/a"];
    const form = readTriggerRef(triggerRef("a.B", { paths }), "trigger");

    paths.push("/b");

    expect(form.kwargs).toEqual({ paths: ["/a"] });
    expect(Object.isFrozen(form)).toBe(true);
    expect(Object.isFrozen(form.kwargs)).toBe(true);
  });

  it.each([
    ["a blank queue", { queue: " " }, "triggerRef() queue must be a non-empty string"],
    ["an empty queue", { queue: "" }, "triggerRef() queue must be a non-empty string"],
    ["a queue that is not a string", { queue: 1 }, "triggerRef() queue must be a non-empty string"],
    ["an unknown option", { poll: 1 }, 'Unknown option "poll" for triggerRef()'],
    ["options that are not an object", "fast", "triggerRef() takes an object, not a string"],
    ["options that are an array", [], "triggerRef() takes an object, not an array"],
  ])("rejects %s", (_label, options, message) => {
    expect(() => triggerRef("a.B", {}, options as never)).toThrow(message);
  });

  it("rejects a bad path or argument, naming the reference", () => {
    expect(() => triggerRef("Incoming")).toThrow("triggerRef() needs the import path");
    expect(() => triggerRef("a.B", { n: () => 1 } as never)).toThrow(
      "triggerRef() argument n holds a function",
    );
  });

  it("is checked where it is read", () => {
    expect(() => readTriggerRef({ classpath: "a.B", kwargs: {} }, "trigger")).toThrow(
      "trigger must come from triggerRef(), not an object",
    );
    expect(() => readTriggerRef(foreign("TriggerRef"), "trigger")).toThrow(
      "trigger comes from a different copy of @apache-airflow/ts-sdk",
    );
  });
});

describe("AssetWatcher", () => {
  it("sends its name and the form of its trigger inside the asset", () => {
    const asset = new Asset({
      name: "incoming",
      uri: "file:///tmp/incoming.csv",
      watchers: [
        new AssetWatcher({
          name: "incoming_file",
          trigger: triggerRef(FILE_DELETE, { filepath: "/tmp/incoming.csv" }, { queue: "default" }),
        }),
        watcher("orders_queue", "my_plugin.triggers.Orders"),
      ],
    });

    expect(formOf(asset)).toEqual({
      __type: "asset",
      name: "incoming",
      uri: "file:///tmp/incoming.csv",
      group: "asset",
      extra: {},
      watchers: [
        {
          name: "incoming_file",
          trigger: {
            classpath: FILE_DELETE,
            kwargs: { filepath: "/tmp/incoming.csv" },
            queue: "default",
          },
        },
        {
          name: "orders_queue",
          trigger: { classpath: "my_plugin.triggers.Orders", kwargs: { poke_interval: 2 } },
        },
      ],
    });
  });

  it("is left out of an asset that has none, as Python leaves it out", () => {
    expect(formOf(new Asset({ name: "a" }))).not.toHaveProperty("watchers");
    expect(formOf(new Asset({ name: "a", watchers: [] }))).not.toHaveProperty("watchers");
  });

  it("is sent before the access control, with the other fields", () => {
    const asset = new Asset({
      name: "a",
      accessControl: { producerTeams: ["sales"] },
      watchers: [watcher()],
    });

    expect(Object.keys(formOf(asset))).toEqual([
      "__type",
      "name",
      "group",
      "extra",
      "watchers",
      "access_control",
    ]);
  });

  it("can be shared by two assets", () => {
    const shared = watcher();

    expect(formOf(new Asset({ name: "a", watchers: [shared] }))["watchers"]).toEqual(
      formOf(new Asset({ name: "b", watchers: [shared] }))["watchers"],
    );
  });

  it("keeps its own copy, so a later edit of the list does not change the asset", () => {
    const watchers = [watcher()];
    const asset = new Asset({ name: "a", watchers });

    watchers.push(watcher("other"));

    expect(formOf(asset)["watchers"]).toHaveLength(1);
    expect(Object.isFrozen(formOf(asset)["watchers"])).toBe(true);
  });

  it("goes wherever its asset goes: a schedule and the outlets of a task", () => {
    const watched = new Asset({ name: "incoming", watchers: [watcher()] });
    const dag = new Dag("watched", { schedule: asset(watched) });
    dag.task("consume", async () => undefined, { outlets: [watched] });
    const serialized = serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Json;
    const expected = [
      {
        name: "incoming",
        trigger: { classpath: "my_plugin.triggers.Incoming", kwargs: { poke_interval: 2 } },
      },
    ];

    expect(serialized["timetable"]).toMatchObject({
      __kwargs: { assets: { __type: "asset", watchers: expected } },
    });
    const [task] = serialized["tasks"] as { __var: { outlets: { __var: Json }[] } }[];
    expect(task!.__var.outlets[0]!.__var["watchers"]).toEqual(expected);
  });

  it.each([
    [
      "not an array",
      "incoming",
      "Asset watchers must be an array of AssetWatcher objects, not a string",
    ],
    ["an object", {}, "Asset watchers must be an array of AssetWatcher objects, not an object"],
    [
      "an item that is a string",
      ["incoming"],
      "Item 0 of the watchers of an Asset must be an AssetWatcher, not a string",
    ],
    [
      "an item that is a plain object",
      [{ name: "w", trigger: triggerRef("a.B") }],
      "Item 0 of the watchers of an Asset must be an AssetWatcher, not an object",
    ],
    [
      "an item from another copy of the package",
      [foreign("AssetWatcher")],
      "Item 0 of the watchers of an Asset comes from a different copy of @apache-airflow/ts-sdk",
    ],
    [
      "undefined in the list",
      [watcher(), undefined],
      "Item 1 of the watchers of an Asset must be an AssetWatcher, not undefined",
    ],
  ])("rejects watchers that are %s", (_label, watchers, message) => {
    expect(() => new Asset({ name: "a", watchers: watchers as never })).toThrow(message);
  });

  it.each([
    [
      "an empty name",
      { name: "", trigger: triggerRef("a.B") },
      "AssetWatcher name cannot be empty",
    ],
    [
      "a blank name",
      { name: "  ", trigger: triggerRef("a.B") },
      "AssetWatcher name cannot be just whitespace",
    ],
    [
      "a name that is not a string",
      { name: 1, trigger: triggerRef("a.B") },
      "AssetWatcher name must be a string, not a number",
    ],
    [
      "a name of 1501 characters",
      { name: "a".repeat(1501), trigger: triggerRef("a.B") },
      "cannot exceed 1500 characters",
    ],
    [
      "no trigger",
      { name: "w" },
      "AssetWatcher trigger must come from triggerRef(), not undefined",
    ],
    [
      "a trigger that is a string",
      { name: "w", trigger: "a.B" },
      "AssetWatcher trigger must come from triggerRef(), not a string",
    ],
    [
      "a trigger from another copy",
      { name: "w", trigger: foreign("TriggerRef") },
      "AssetWatcher trigger comes from a different copy",
    ],
    [
      "an unknown option",
      { name: "w", trigger: triggerRef("a.B"), queue: "q" },
      'Unknown option "queue" for AssetWatcher',
    ],
    ["options that are not an object", "w", "AssetWatcher takes an object, not a string"],
  ])("rejects %s", (_label, options, message) => {
    expect(() => new AssetWatcher(options as AssetWatcherOptions)).toThrow(message);
  });
});

describe("retryPolicyRef", () => {
  const LLM = "airflow.providers.common.ai.policies.retry.LLMRetryPolicy";

  it("holds the path and a copy of the arguments, frozen", () => {
    const kwargs = { llm_conn_id: "pydanticai_default", include_traceback: true, tags: ["a"] };

    const ref = retryPolicyRef(LLM, kwargs);
    kwargs.tags.push("b");

    expect(ref).toBeInstanceOf(PythonRetryPolicyRef);
    expect(pythonRetryPolicyForm(ref)).toEqual({
      path: LLM,
      kwargs: { llm_conn_id: "pydanticai_default", include_traceback: true, tags: ["a"] },
    });
    expect(Object.isFrozen(pythonRetryPolicyForm(ref))).toBe(true);
    expect(Object.isFrozen(pythonRetryPolicyForm(ref).kwargs)).toBe(true);
  });

  it("takes no arguments for a policy object of a module", () => {
    expect(pythonRetryPolicyForm(retryPolicyRef("my_policies.orders_classifier"))).toEqual({
      path: "my_policies.orders_classifier",
      kwargs: {},
    });
  });

  it("is opaque", () => {
    expect(Object.keys(retryPolicyRef(LLM))).toEqual([]);
  });

  it.each([
    ["an empty path", "", '""'],
    ["a path with no module", "orders_classifier", '"orders_classifier"'],
    ["a path with a space", "my_policies.orders classifier", '"my_policies.orders classifier"'],
    ["a number", 3, "a number"],
    ["undefined", undefined, "undefined"],
  ])("rejects %s as the path", (_label, path, found) => {
    expect(() => retryPolicyRef(path as string)).toThrow(
      `retryPolicyRef() needs the import path of a Python retry policy, or a function that returns one, such as "my_policies.orders_classifier", not ${found}`,
    );
  });

  it.each([
    ["an array", []],
    ["a string", "x"],
    ["null", null],
  ])("rejects %s as the arguments", (_label, kwargs) => {
    expect(() => retryPolicyRef(LLM, kwargs as never)).toThrow(
      "retryPolicyRef() arguments must be an object",
    );
  });

  it.each([
    ["a Date", { since: new Date(0) }, "since", "a Date"],
    ["a function", { check: () => true }, "check", "a function"],
    ["NaN", { limit: Number.NaN }, "limit", "NaN"],
    ["a Map", { rows: new Map() }, "rows", "a Map"],
    ["a nested bad value", { a: { b: [1, new Set()] } }, "a.b[1]", "a Set"],
  ])("rejects %s inside the arguments", (_label, kwargs, path, found) => {
    expect(() => retryPolicyRef(LLM, kwargs as never)).toThrow(
      `retryPolicyRef() arguments holds ${found} at ${path}, which JSON cannot carry`,
    );
  });
});
