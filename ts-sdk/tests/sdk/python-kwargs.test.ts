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

import { Asset, AssetAlias } from "../../src/sdk/assets.js";
import { brand } from "../../src/sdk/brand.js";
import {
  checkImportPath,
  encodePythonKwargs,
  parseOffsetDateTime,
  Timedelta,
  timedelta,
  type PythonKwargs,
} from "../../src/sdk/python-kwargs.js";

interface GoldenCase {
  readonly name: string;
  readonly python: string;
  readonly kwargs: Record<string, unknown>;
}

// What Python writes for each case, from tests/fixtures/python-kwargs.json.
const GOLDEN = JSON.parse(
  readFileSync(fileURLToPath(new URL("../fixtures/python-kwargs.json", import.meta.url)), "utf8"),
) as { cases: GoldenCase[] };

const orders = () =>
  new Asset({
    name: "orders",
    uri: "file:///tmp/orders",
    group: "sales",
    extra: { owner: "ts" },
  });
const customers = () => new Asset({ name: "customers", uri: "file:///tmp/customers" });
const daily = () => new AssetAlias({ name: "daily_exports", group: "sales" });

const BUILDERS: Record<string, () => PythonKwargs> = {
  scalars: () => ({
    text: "us",
    count: 3,
    ratio: 2.5,
    flag: true,
    off: false,
    nothing: null,
    negative: -7,
  }),
  "empty containers": () => ({ items: [], options: {} }),
  "list of mixed values": () => ({ items: [1, "a", null, [2.5, true], { k: "v" }] }),
  "nested map": () => ({ options: { a: 1, nested: { b: [1, { c: null }], d: {} } } }),
  "datetime with milliseconds": () => ({ since: new Date("2026-12-01T08:30:00.123Z") }),
  "datetime at the epoch": () => ({ since: new Date(0) }),
  "datetime before the epoch": () => ({ since: new Date("1969-07-20T20:17:40Z") }),
  "datetime at the first instant Python holds": () => ({ since: new Date("0001-01-01T00:00:00Z") }),
  "datetime at the last instant Python holds": () => ({
    since: new Date("9999-12-31T23:59:59.999Z"),
  }),
  "timedelta of an hour": () => ({ grace: timedelta({ hours: 1 }) }),
  "timedelta of every part": () => ({
    grace: timedelta({ days: 1, hours: 2, minutes: 3, seconds: 4, milliseconds: 5 }),
  }),
  "negative timedelta": () => ({ grace: timedelta({ minutes: -90 }) }),
  "timedelta of a millisecond": () => ({ grace: timedelta({ milliseconds: 1 }) }),
  "timedelta whose parts do not add exactly in floating point": () => ({
    grace: timedelta({ seconds: 0.1, milliseconds: 200 }),
  }),
  "zero timedelta": () => ({ grace: timedelta({}) }),
  "typed values in containers": () => ({
    windows: [timedelta({ hours: 1 }), timedelta({ hours: 2 })],
    bounds: { from: new Date("2026-01-01T00:00:00Z"), every: timedelta({ days: 1 }) },
  }),
  asset: () => ({ asset: orders() }),
  "asset reference by name": () => ({ asset: Asset.ref({ name: "customers" }) }),
  "asset reference by uri": () => ({ asset: Asset.ref({ uri: "file:///tmp/customers" }) }),
  alias: () => ({ asset: daily() }),
  condition: () => ({ asset: orders().or(customers()) }),
  "nested condition in a list and a map": () => ({
    conditions: [orders().and(customers()).or(daily())],
    by_name: { first: orders().and(customers()) },
  }),
};

describe("what Python writes for the arguments of a reference", () => {
  it("has a case for each builder", () => {
    expect(GOLDEN.cases.map((c) => c.name)).toEqual(Object.keys(BUILDERS));
  });

  it.each(GOLDEN.cases.map((c) => [c.name, c] as const))("%s", (name, golden) => {
    const kwargs = BUILDERS[name]!();
    expect(encodePythonKwargs(kwargs, "ref()")).toEqual(golden.kwargs);
  });
});

describe("timedelta", () => {
  it.each([
    [{ days: 1 }, 86_400],
    [{ hours: 1.5 }, 5_400],
    [{ minutes: 2, seconds: 3 }, 123],
    [{ milliseconds: 1500 }, 1.5],
    [{ days: 1, hours: -25 }, -3_600],
    [{ seconds: 0.1, milliseconds: 200 }, 0.3],
    [{}, 0],
  ])("adds up %j to %d seconds", (parts, seconds) => {
    expect(timedelta(parts).totalSeconds).toBe(seconds);
  });

  it("is an immutable Timedelta", () => {
    const duration = timedelta({ hours: 1 });

    expect(duration).toBeInstanceOf(Timedelta);
    expect(Object.isFrozen(duration)).toBe(true);
    expect(() => {
      (duration as { totalSeconds: number }).totalSeconds = 1;
    }).toThrow(TypeError);
  });

  it.each([
    ["not an object", 3_600, "timedelta() takes an object of parts, not a number"],
    ["an array", [], "timedelta() takes an object of parts, not an array"],
    ["an unknown part", { weeks: 1 }, 'Unknown part "weeks" for timedelta()'],
    ["an inherited name", { constructor: 1 }, 'Unknown part "constructor" for timedelta()'],
    ["a string part", { hours: "1" }, "timedelta() hours must be a finite number, not a string"],
    ["NaN", { seconds: NaN }, "timedelta() seconds must be a finite number, not NaN"],
    ["Infinity", { days: Infinity }, "timedelta() days must be a finite number, not Infinity"],
    ["undefined", { days: undefined }, "timedelta() days must be a finite number, not undefined"],
    [
      "more than Python holds",
      { days: 1_000_000_000 },
      "timedelta() is longer than the 999999999 days Python can hold",
    ],
    [
      "less than Python holds",
      { days: -1_000_000_000 },
      "timedelta() is longer than the 999999999 days Python can hold",
    ],
  ])("rejects %s", (_label, parts, message) => {
    expect(() => timedelta(parts as never)).toThrow(message);
  });

  it("accepts the longest duration Python holds", () => {
    expect(timedelta({ days: 999_999_999 }).totalSeconds).toBe(999_999_999 * 86_400);
  });
});

describe("encodePythonKwargs", () => {
  const encode = (kwargs: unknown) => encodePythonKwargs(kwargs, "ref()");

  it("sends no arguments as an empty map", () => {
    expect(encode(undefined)).toEqual({});
    expect(encode({})).toEqual({});
  });

  it("keeps the order of the keys", () => {
    expect(Object.keys(encode({ b: 1, a: 2, c: 3 }))).toEqual(["b", "a", "c"]);
  });

  it("keeps a key named like an object property, and does not change a prototype", () => {
    const kwargs = JSON.parse('{"__proto__": {"x": 1}, "constructor": 2}') as PythonKwargs;
    const encoded = encode(kwargs);

    expect(Object.getPrototypeOf(encoded)).toBe(Object.prototype);
    expect(Object.keys(encoded)).toEqual(["__proto__", "constructor"]);
    expect(encoded["constructor"]).toBe(2);
  });

  it("wraps a map that looks like a tagged value, so a value never reads as a type", () => {
    expect(encode({ value: { __type: "datetime", __var: 1 } })).toEqual({
      value: { __type: "dict", __var: { __type: "datetime", __var: 1 } },
    });
  });

  it("accepts an object with a null prototype", () => {
    const options = Object.assign(Object.create(null) as object, { a: 1 }) as PythonKwargs;

    expect(encode({ options })).toEqual({ options: { __type: "dict", __var: { a: 1 } } });
  });

  it("copies a Date as the instant it holds, so a later edit does not change it", () => {
    const since = new Date("2026-12-01T00:00:00Z");
    const encoded = encode({ since });

    since.setUTCFullYear(2000);

    expect(encoded).toEqual({ since: { __type: "datetime", __var: 1_796_083_200 } });
  });

  it("accepts a shared value that does not loop back", () => {
    const shared = { a: 1 };

    expect(() => encode({ first: shared, second: [shared, shared] })).not.toThrow();
  });

  it.each([
    ["undefined", { a: undefined }, "a holds undefined"],
    ["NaN", { a: NaN }, "a holds NaN"],
    ["Infinity", { a: Infinity }, "a holds Infinity"],
    ["negative Infinity", { a: -Infinity }, "a holds -Infinity"],
    ["a function", { a: () => 1 }, "a holds a function"],
    ["a symbol", { a: Symbol("s") }, "a holds a symbol"],
    ["a bigint", { a: 1n }, "a holds a bigint"],
    ["a Map", { a: new Map() }, "a holds a Map"],
    ["a Set", { a: new Set() }, "a holds a Set"],
    ["a class instance", { a: new (class Lookalike {})() }, "a holds a Lookalike"],
    ["a regular expression", { a: /x/ }, "a holds a RegExp"],
    ["an ArrayBuffer", { a: new ArrayBuffer(1) }, "a holds an ArrayBuffer"],
    ["a Promise", { a: Promise.resolve() }, "a holds a Promise"],
  ])("rejects %s, naming the key", (_label, kwargs, message) => {
    expect(() => encode(kwargs)).toThrow(
      `ref() argument ${message}, which a Python reference cannot take`,
    );
  });

  it("names the path of a bad value deep in the arguments", () => {
    expect(() => encode({ a: { b: [1, { c: undefined }] } })).toThrow(
      "argument a.b[1].c holds undefined",
    );
    expect(() => encode({ a: [[NaN]] })).toThrow("argument a[0][0] holds NaN");
  });

  it("rejects a hole in a sparse array as undefined", () => {
    // eslint-disable-next-line no-sparse-arrays
    expect(() => encode({ a: [1, , 3] })).toThrow("argument a[1] holds undefined");
  });

  it.each([
    ["an invalid Date", new Date(NaN)],
    ["a Date before the year 1", new Date(-62_135_596_800_001)],
    ["a Date after the year 9999", new Date(253_402_300_800_000)],
  ])("rejects %s", (_label, since) => {
    expect(() => encode({ since })).toThrow(
      "ref() argument since is a Date Python cannot hold; use a valid Date from the year 1 to 9999",
    );
  });

  it("rejects an array that holds itself", () => {
    const loop: unknown[] = [];
    loop.push(loop);

    expect(() => encode({ a: loop })).toThrow("ref() argument a[0] refers back to itself");
  });

  it("rejects an object that holds itself", () => {
    const loop: Record<string, unknown> = {};
    loop["self"] = { again: loop };

    expect(() => encode({ loop })).toThrow("ref() argument loop.self.again refers back to itself");
  });

  it("rejects the map of arguments that holds itself", () => {
    const kwargs: Record<string, unknown> = {};
    kwargs["me"] = kwargs;

    expect(() => encode(kwargs)).toThrow("ref() argument me refers back to itself");
  });

  it.each([
    ["a string", "a=1", "not a string"],
    ["an array", [], "not an array"],
    ["a Map", new Map(), "not a Map"],
    ["null", null, "not null"],
  ])("rejects arguments that are %s", (_label, kwargs, found) => {
    expect(() => encode(kwargs)).toThrow(`ref() arguments must be an object, ${found}`);
  });

  it("rejects a Timedelta from another copy of the package", () => {
    const foreign = Object.create(null) as object;
    brand(foreign, "Timedelta");

    expect(() => encode({ grace: foreign })).toThrow(
      "ref() argument grace comes from a different copy of @apache-airflow/ts-sdk",
    );
  });

  it("rejects an asset from another copy of the package", () => {
    const foreign = Object.create(null) as object;
    brand(foreign, "AssetExpression");

    expect(() => encode({ a: foreign })).toThrow(
      "ref() argument a comes from a different copy of @apache-airflow/ts-sdk",
    );
  });
});

describe("checkImportPath", () => {
  it.each(["airflow.timetables.simple.OnceTimetable", "my_plugin.Workday", "a.b"])(
    "accepts %s",
    (path) => {
      expect(checkImportPath("ref()", path)).toBe(path);
    },
  );

  it.each([
    ["an empty string", "", '""'],
    ["a name without a module", "Workday", '"Workday"'],
    ["a path with a space", "my_plugin.Work day", '"my_plugin.Work day"'],
    ["a space in the module", "my plugin.Workday", '"my plugin.Workday"'],
    ["a leading dot", ".Workday", '".Workday"'],
    ["a trailing dot", "my_plugin.", '"my_plugin."'],
    ["an empty segment", "my_plugin..Workday", '"my_plugin..Workday"'],
    ["a number", 3, "a number"],
    ["undefined", undefined, "undefined"],
  ])("rejects %s", (_label, path, found) => {
    expect(() => checkImportPath("ref()", path)).toThrow(
      `ref() needs the import path of a Python class, such as "my_plugin.timetables.Workday", not ${found}`,
    );
  });
});

describe("checkImportPath wording", () => {
  it("names what the path is for, when the caller says", () => {
    expect(() =>
      checkImportPath("ref()", "Workday", "a Python policy", "my_policies.classify"),
    ).toThrow(
      'ref() needs the import path of a Python policy, such as "my_policies.classify", not "Workday"',
    );
  });
});

describe("parseOffsetDateTime", () => {
  it.each([
    ["a Z offset", "2026-12-01T08:30:00Z", Date.UTC(2026, 11, 1, 8, 30)],
    ["a positive offset", "2026-12-01T08:30:00+01:00", Date.UTC(2026, 11, 1, 7, 30)],
    ["a negative offset", "2026-12-01T08:30:00-05:30", Date.UTC(2026, 11, 1, 14, 0)],
    ["no seconds", "2026-12-01T08:30Z", Date.UTC(2026, 11, 1, 8, 30)],
    ["a fraction", "2026-12-01T08:30:00.123456Z", Date.UTC(2026, 11, 1, 8, 30, 0, 123)],
  ])("reads %s", (_what, text, instant) => {
    expect(parseOffsetDateTime(text)).toBe(instant);
  });

  it.each([
    ["no offset", "2026-12-01T08:30:00"],
    ["no time", "2026-12-01"],
    ["a day that does not exist", "2026-02-30T00:00:00Z"],
    ["an offset of 24 hours", "2026-12-01T08:30:00+24:00"],
    ["a year Python cannot hold", "0000-01-01T00:00:00Z"],
  ])("answers undefined for %s", (_what, text) => {
    expect(parseOffsetDateTime(text)).toBeUndefined();
  });
});
