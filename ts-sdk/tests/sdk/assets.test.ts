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
  AssetCondition,
  AssetRef,
  checkTaskAssets,
  encodeTaskAssets,
  hasAssetBrand,
  readAssetExpression,
  type AssetExpression,
} from "../../src/sdk/assets.js";
import { Dag, getDagTaskRecords } from "../../src/sdk/dag.js";

type Json = Record<string, unknown>;

interface GoldenCase {
  readonly name: string;
  readonly python: string;
  readonly flat: Json;
  readonly task?: { __type: string; __var: Json };
}

// What Python writes for each case, from tests/fixtures/assets-python.json.
const GOLDEN = JSON.parse(
  readFileSync(fileURLToPath(new URL("../fixtures/assets-python.json", import.meta.url)), "utf8"),
) as { cases: GoldenCase[] };

const orders = () =>
  new Asset({
    name: "orders",
    uri: "file:///tmp/orders",
    group: "sales",
    extra: { owner: "ts", tags: ["a", 1, null] },
    accessControl: { producerTeams: ["sales"], consumerTeams: ["finance"], allowGlobal: false },
  });
const customers = () => new Asset({ name: "customers", uri: "file:///tmp/customers" });
const daily = () => new AssetAlias({ name: "daily_exports", group: "sales" });

const BUILDERS: Record<string, () => AssetExpression> = {
  "asset with every option": orders,
  "asset with the default access control": () =>
    new Asset({ name: "orders", uri: "file:///tmp/orders", accessControl: {} }),
  "asset that only turns allow_global off": () =>
    new Asset({
      name: "orders",
      uri: "file:///tmp/orders",
      accessControl: { allowGlobal: false },
    }),
  "asset with consumer teams only": () =>
    new Asset({
      name: "orders",
      uri: "file:///tmp/orders",
      accessControl: { consumerTeams: ["finance"] },
    }),
  "asset with a name only": () => new Asset({ name: "orders" }),
  "asset with a URI only": () => new Asset({ uri: "file:///tmp/orders" }),
  "asset reference by name": () => Asset.ref({ name: "orders" }),
  "asset reference by URI": () => Asset.ref({ uri: "file:///tmp/orders" }),
  alias: () => new AssetAlias({ name: "daily_exports" }),
  "alias with a group": daily,
  "and condition": () => Asset.all(orders(), customers(), daily()),
  "or condition": () => Asset.any(orders(), customers()),
  "nested condition": () => Asset.any(orders(), Asset.all(customers(), daily())),
};

const formOf = (value: unknown) => readAssetExpression(value, "value").form;

/** What Airflow does with an asset that leaves out its name or URI: the other stands in. */
function completed<T extends Json>(fields: T): T {
  if (fields["__type"] !== "asset") return fields;
  const name = fields["name"] ?? fields["uri"];
  const uri = fields["uri"] ?? fields["name"];
  return { ...fields, name, uri };
}

describe("what Python writes", () => {
  it("has a case for each builder", () => {
    expect(GOLDEN.cases.map((c) => c.name)).toEqual(Object.keys(BUILDERS));
  });

  it.each(GOLDEN.cases.map((c) => [c.name, c] as const))("%s, as a schedule", (name, golden) => {
    const form = formOf(BUILDERS[name]!());
    const asset = (node: Json): Json => {
      const filled = completed(node);
      return Array.isArray(filled["objects"])
        ? { ...filled, objects: (filled["objects"] as Json[]).map(asset) }
        : filled;
    };

    expect(asset(form)).toEqual(golden.flat);
  });

  it.each(GOLDEN.cases.filter((c) => c.task).map((c) => [c.name, c] as const))(
    "%s, as a task inlet or outlet",
    (name, golden) => {
      const [wrapped] = encodeTaskAssets([BUILDERS[name]!()], "outlets") as [
        { __type: string; __var: Json },
      ];

      expect(wrapped.__type).toBe(golden.task!.__type);
      expect(completed({ __type: wrapped.__type, ...wrapped.__var })).toEqual({
        __type: golden.task!.__type,
        ...golden.task!.__var,
      });
    },
  );
});

describe("Asset", () => {
  it("sends the name and the URI as the author wrote them", () => {
    expect(formOf(new Asset({ name: "orders" }))).toEqual({
      __type: "asset",
      name: "orders",
      group: "asset",
      extra: {},
    });
    expect(formOf(new Asset({ uri: "S3://Lake/Orders/" }))).toEqual({
      __type: "asset",
      uri: "S3://Lake/Orders/",
      group: "asset",
      extra: {},
    });
  });

  it("leaves access control out until it differs from Python's default", () => {
    const control = (accessControl: object) =>
      formOf(new Asset({ name: "a", accessControl }))["access_control"];

    expect(control({})).toBeUndefined();
    expect(control({ producerTeams: [], allowGlobal: true })).toBeUndefined();
    expect(control({ producerTeams: ["a"] })).toEqual({
      producer_teams: ["a"],
      allow_global: true,
    });
    expect(control({ consumerTeams: [] })).toEqual({
      producer_teams: [],
      allow_global: true,
      consumer_teams: [],
    });
  });

  it("keeps its own copy of the extra, so a later edit does not change it", () => {
    const extra = { owner: "ts", tags: ["a"] };
    const asset = new Asset({ name: "orders", extra });

    extra.owner = "someone";
    extra.tags.push("b");

    expect(formOf(asset)["extra"]).toEqual({ owner: "ts", tags: ["a"] });
    expect(Object.isFrozen(formOf(asset)["extra"])).toBe(true);
  });

  it.each([
    ["no name or URI", {}, "Asset requires either a name or a uri"],
    ["an empty name", { name: "" }, "Asset name cannot be empty"],
    ["a blank URI", { uri: "  " }, "Asset uri cannot be just whitespace"],
    ["a name that is not a string", { name: 1 }, "Asset name must be a string, not a number"],
    ["a name of 1501 characters", { name: "a".repeat(1501) }, "cannot exceed 1500 characters"],
    ["a reserved name", { name: "self" }, "prohibited name for asset: self"],
    ["another reserved name", { name: "context" }, "prohibited name for asset: context"],
    ["the airflow scheme", { uri: "airflow://x" }, "Asset scheme 'airflow' is reserved"],
    [
      "the airflow scheme in capitals",
      { uri: "AIRFLOW://x" },
      "Asset scheme 'airflow' is reserved",
    ],
    ["a group of only spaces", { name: "a", group: " " }, "Asset group cannot be just whitespace"],
    [
      "an extra that is a list",
      { name: "a", extra: [] },
      "Asset extra must be an object, not an array",
    ],
    ["an extra with a Date", { name: "a", extra: { at: new Date() } }, "which JSON cannot carry"],
    ["an extra with NaN", { name: "a", extra: { n: NaN } }, "NaN"],
    ["an unknown option", { name: "a", watchers: [] }, 'Unknown option "watchers" for Asset'],
    [
      "a blank producer team",
      { name: "a", accessControl: { producerTeams: [" "] } },
      "producerTeams must be an array of non-empty strings",
    ],
    [
      "allowGlobal that is not a boolean",
      { name: "a", accessControl: { allowGlobal: "no" } },
      "allowGlobal must be true or false",
    ],
    [
      "an unknown access control option",
      { name: "a", accessControl: { teams: [] } },
      'Unknown option "teams" for Asset access control',
    ],
  ])("rejects %s", (_label, options, message) => {
    expect(() => new Asset(options as never)).toThrow(message);
  });

  it("accepts a name of 1500 code points, counting an emoji once", () => {
    expect(() => new Asset({ name: "😀".repeat(1500) })).not.toThrow();
    expect(() => new Asset({ name: "😀".repeat(1501) })).toThrow("cannot exceed 1500");
  });

  it("accepts an empty group, as Python does", () => {
    expect(formOf(new Asset({ name: "a", group: "" }))["group"]).toBe("");
  });

  it("rejects a call without an object", () => {
    expect(() => new Asset(undefined as never)).toThrow("Asset takes an object, not");
  });
});

describe("Asset.ref and AssetAlias", () => {
  it("refers to an asset by name or by URI", () => {
    expect(formOf(Asset.ref({ name: "orders" }))).toEqual({ __type: "asset_ref", name: "orders" });
    expect(formOf(Asset.ref({ uri: "s3://lake/orders" }))).toEqual({
      __type: "asset_ref",
      uri: "s3://lake/orders",
    });
    expect(Asset.ref({ name: "orders" })).toBeInstanceOf(AssetRef);
  });

  it.each([
    ["both", { name: "a", uri: "b" }, "either a name or a uri, not both"],
    ["neither", {}, "either a name or a uri, not both"],
    ["an empty name", { name: "" }, "Asset reference name cannot be empty"],
    ["an unknown key", { name: "a", group: "g" }, 'Unknown option "group"'],
  ])("rejects a reference with %s", (_label, key, message) => {
    expect(() => Asset.ref(key as never)).toThrow(message);
  });

  it("defaults the group of an alias", () => {
    expect(formOf(new AssetAlias({ name: "exports" }))).toEqual({
      __type: "asset_alias",
      name: "exports",
      group: "asset",
    });
  });

  it("rejects an alias without a name or with a blank one", () => {
    expect(() => new AssetAlias({} as never)).toThrow("AssetAlias name must be a string");
    expect(() => new AssetAlias({ name: " " })).toThrow(
      "AssetAlias name cannot be just whitespace",
    );
  });
});

describe("conditions", () => {
  it("combines with Asset.all and Asset.any", () => {
    const all = Asset.all(orders(), customers());
    const any = Asset.any(all, daily());

    expect(all).toBeInstanceOf(AssetCondition);
    expect((formOf(any)["objects"] as Json[]).map((object) => object["__type"])).toEqual([
      "asset_all",
      "asset_alias",
    ]);
  });

  it("builds the same condition from and() and or() as from the static methods", () => {
    const a = orders();
    const b = customers();
    const c = daily();

    expect(formOf(a.and(b, c))).toEqual(formOf(Asset.all(a, b, c)));
    expect(formOf(a.or(b, c))).toEqual(formOf(Asset.any(a, b, c)));
    expect(formOf(a.and(b).or(c))).toEqual(formOf(Asset.any(Asset.all(a, b), c)));
    expect(formOf(c.and(Asset.ref({ name: "x" })))).toMatchObject({ __type: "asset_all" });
    expect(formOf(Asset.all(a, b).and(c))).toEqual(formOf(Asset.all(Asset.all(a, b), c)));
  });

  it("needs batching when an and joins several objects, anywhere", () => {
    const batching = (value: AssetExpression) => readAssetExpression(value, "v").requiresBatching;

    expect(batching(orders())).toBe(false);
    expect(batching(Asset.all(orders()))).toBe(false);
    expect(batching(Asset.any(orders(), customers()))).toBe(false);
    expect(batching(Asset.all(orders(), customers()))).toBe(true);
    expect(batching(Asset.any(orders(), Asset.all(customers(), daily())))).toBe(true);
    expect(batching(Asset.all(Asset.any(orders(), customers())))).toBe(false);
  });

  it("rejects a condition with no items", () => {
    expect(() => Asset.all()).toThrow("Asset.all() needs at least one asset");
    expect(() => Asset.any()).toThrow("Asset.any() needs at least one asset");
  });

  it("rejects an item that is not an asset, naming its place", () => {
    expect(() => Asset.all(orders(), "customers" as never)).toThrow(
      "Item 1 of Asset.all() must be an asset, an alias, a reference or a condition of them, not a string",
    );
    expect(() => orders().or({ name: "x" } as never)).toThrow("Item 1 of Asset.any()");
  });
});

describe("an asset from another copy of the package", () => {
  const stray = Object.defineProperty({}, Symbol.for("airflow.ts-sdk.AssetExpression"), {
    value: true,
  });

  it("is told apart from a stray object", () => {
    expect(hasAssetBrand(orders())).toBe(true);
    expect(hasAssetBrand(stray)).toBe(true);
    expect(hasAssetBrand({ name: "orders" })).toBe(false);
    expect(hasAssetBrand("orders")).toBe(false);
    expect(hasAssetBrand(null)).toBe(false);
  });

  it("fails with the duplicate-copy hint, not as a plain object", () => {
    expect(() => Asset.all(stray as never)).toThrow(
      "Item 0 of Asset.all() comes from a different copy of @apache-airflow/ts-sdk",
    );
    expect(() => readAssetExpression(stray, "the condition")).toThrow(
      "the condition comes from a different copy",
    );
  });
});

describe("the assets of a task", () => {
  const spec = {
    inlets: [customers(), Asset.ref({ uri: "s3://lake/raw" })],
    outlets: [orders(), daily()],
  };

  function task(taskSpec: object): Json {
    const dag = new Dag("assets_dag");
    dag.task("work", async () => undefined, taskSpec);
    const tasks = (serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Json)["tasks"] as {
      __var: Json;
    }[];
    return tasks[0]!.__var;
  }

  it("wraps each inlet and outlet as Python's serializer does", () => {
    const serialized = task(spec);

    expect(serialized["inlets"]).toEqual([
      {
        __type: "asset",
        __var: { name: "customers", uri: "file:///tmp/customers", group: "asset", extra: {} },
      },
      { __type: "asset_ref", __var: { uri: "s3://lake/raw" } },
    ]);
    expect((serialized["outlets"] as Json[]).map((item) => item["__type"])).toEqual([
      "asset",
      "asset_alias",
    ]);
    expect((serialized["outlets"] as { __var: Json }[])[1]!.__var).toEqual({
      name: "daily_exports",
      group: "sales",
    });
  });

  it("leaves out an empty list, which is the schema's default", () => {
    const serialized = task({ inlets: [], outlets: [] });

    expect(serialized).not.toHaveProperty("inlets");
    expect(serialized).not.toHaveProperty("outlets");
    expect(task({})).not.toHaveProperty("outlets");
  });

  it("records the objects themselves, so a runtime can find the task's own assets", () => {
    const dag = new Dag("assets_dag");
    const outlet = orders();
    dag.task("work", async () => undefined, { outlets: [outlet] });

    expect(getDagTaskRecords(dag).get("work")!.spec.outlets![0]).toBe(outlet);
  });

  it("keeps a mapped task's assets in its partial arguments, where Airflow reads them", () => {
    const dag = new Dag("assets_dag");
    dag
      .task("work", async ({ n }: { n: number }) => n, { outlets: [orders()] })
      .expand({ n: [1, 2] });
    const serialized = (serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Json)[
      "tasks"
    ] as { __var: Json }[];
    const mapped = serialized[0]!.__var;

    expect(mapped).not.toHaveProperty("outlets");
    expect((mapped["partial_kwargs"] as Json)["outlets"]).toEqual([
      { __type: "asset", __var: formOutletVar() },
    ]);
  });

  it.each([
    ["a condition", { outlets: [Asset.all(orders(), customers())] }, "Item 0 of outlets of task"],
    ["an inlet that is a condition", { inlets: [Asset.any(orders())] }, "is a condition"],
    ["a string", { outlets: ["orders"] }, "Item 0 of outlets of task"],
    ["one asset instead of a list", { outlets: orders() }, "must be an array of assets"],
    ["null", { inlets: null }, "must be an array of assets"],
  ])("rejects %s when the task is declared", (_label, taskSpec, message) => {
    const dag = new Dag("assets_dag");
    expect(() => dag.task("work", async () => undefined, taskSpec as never)).toThrow(message);
  });

  it("names the task and the Dag in an error", () => {
    expect(() => checkTaskAssets('task "work" of Dag "d"', { outlets: [1] })).toThrow(
      'Item 0 of outlets of task "work" of Dag "d" must be an asset',
    );
  });

  it("encodes nothing for an unrelated spec", () => {
    expect(() => checkTaskAssets("task", { retries: 2 })).not.toThrow();
  });
});

function formOutletVar(): Json {
  return (encodeTaskAssets([orders()], "outlets")[0] as { __var: Json }).__var;
}
