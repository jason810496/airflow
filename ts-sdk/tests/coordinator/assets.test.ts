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

import { describe, expect, it, vi } from "vitest";

import {
  createTaskAssets,
  InactiveAssetsError,
  type AssetRequests,
  type TaskAssetsState,
} from "../../src/coordinator/assets.js";
import type { AssetProfile, StartupDetails } from "../../src/coordinator/protocol.js";
import { Asset, AssetAlias } from "../../src/sdk/assets.js";
import * as schedules from "../../src/sdk/schedules.js";

const ORDERS = new Asset({ name: "orders", uri: "file:///data/orders", extra: { owner: "sales" } });
const CUSTOMERS = new Asset({ name: "customers", uri: "file:///data/customers" });
const EXPORTS = new AssetAlias({ name: "daily_exports" });

function detailsWith(
  taskAssets?: {
    inlets?: AssetProfile[];
    outlets?: AssetProfile[];
    schedule_assets?: AssetProfile[];
  },
  consumed: Record<string, unknown>[] = [],
): StartupDetails {
  return {
    ti_context: {
      ...(taskAssets !== undefined && { task_assets: taskAssets }),
      dag_run: { consumed_asset_events: consumed },
    },
  } as unknown as StartupDetails;
}

function profile(name: string, uri: string): AssetProfile {
  return { name, uri, type: "Asset" };
}

/** A supervisor that knows the assets in `known`, by name and by URI, and normalizes by lower-casing. */
function fakeRequests(
  options: {
    known?: { name: string; uri: string; extra?: object }[];
    inactive?: AssetProfile[];
  } = {},
) {
  const known = options.known ?? [];
  const requests = {
    normalizeAssetUris: vi.fn(async (uris: readonly string[]) =>
      Object.fromEntries(uris.map((uri) => [uri, uri.toLowerCase().replace(/\/$/, "")])),
    ),
    getAssetByName: vi.fn(async (name: string) => {
      const found = known.find((asset) => asset.name === name);
      return found ? { group: "asset", ...found } : null;
    }),
    getAssetByUri: vi.fn(async (uri: string) => {
      const found = known.find((asset) => asset.uri === uri);
      return found ? { group: "asset", ...found } : null;
    }),
    validateInletsAndOutlets: vi.fn(async () => options.inactive ?? []),
  };
  return requests as typeof requests & AssetRequests;
}

function connected(state: TaskAssetsState, requests: AssetRequests): TaskAssetsState {
  state.connect(requests);
  return state;
}

describe("the assets of a task from its run context", () => {
  it("reports each kind of outlet as Python's AssetProfile", () => {
    const state = createTaskAssets(
      detailsWith({
        outlets: [
          profile("orders", "file:///data/orders"),
          { name: "by_name", type: "AssetNameRef" },
          { uri: "file:///data/raw", type: "AssetUriRef" },
          { name: "daily_exports", type: "AssetAlias" },
        ],
      }),
    );

    expect(state.report()).toEqual({
      task_outlets: [
        { name: "orders", uri: "file:///data/orders", type: "Asset" },
        { name: "by_name", type: "AssetNameRef" },
        { uri: "file:///data/raw", type: "AssetUriRef" },
        { name: "daily_exports", type: "AssetAlias" },
      ],
      outlet_events: [],
    });
  });

  it("reports nothing for a task without assets", () => {
    expect(createTaskAssets(detailsWith({})).report()).toEqual({
      task_outlets: [],
      outlet_events: [],
    });
    expect(createTaskAssets(detailsWith()).report()).toEqual({
      task_outlets: [],
      outlet_events: [],
    });
  });

  it.each([
    [{ type: "Asset", name: "orders" }],
    [{ type: "AssetNameRef" }],
    [{ type: "AssetUriRef", name: "x" }],
    [{ type: "Table", name: "x" }],
  ])("rejects an asset it cannot read: %j", (wire) => {
    expect(() => createTaskAssets(detailsWith({ outlets: [wire as AssetProfile] }))).toThrow(
      "cannot read",
    );
  });

  it("sends no request for a task without assets", async () => {
    const requests = fakeRequests();
    await connected(createTaskAssets(detailsWith({})), requests).prepare();

    expect(requests.validateInletsAndOutlets).not.toHaveBeenCalled();
    expect(requests.normalizeAssetUris).not.toHaveBeenCalled();
  });
});

describe("outletEvents", () => {
  function producer() {
    const state = createTaskAssets(
      detailsWith({
        outlets: [
          profile("orders", "file:///data/orders"),
          profile("customers", "file:///data/customers"),
          { name: "daily_exports", type: "AssetAlias" },
        ],
      }),
    );
    const requests = fakeRequests();
    return { state: connected(state, requests), requests };
  }

  it("records the extra of an asset under the name and URI the run context holds", () => {
    const { state } = producer();

    state.outletEvents(ORDERS).setExtra({ rows: 42 });

    expect(state.report().outlet_events).toEqual([
      { dest_asset_key: { name: "orders", uri: "file:///data/orders" }, extra: { rows: 42 } },
    ]);
  });

  it("takes the normalized URI of the run context for an asset written another way", () => {
    const state = createTaskAssets(
      detailsWith({ outlets: [profile("customers", "file:///data/customers")] }),
    );

    state
      .outletEvents(new Asset({ name: "customers", uri: "FILE:///data/Customers/" }))
      .setExtra({ rows: 1 });

    expect(state.report().outlet_events).toEqual([
      { dest_asset_key: { name: "customers", uri: "file:///data/customers" }, extra: { rows: 1 } },
    ]);
  });

  it("gives an asset with only a URI the URI as its name", () => {
    const state = createTaskAssets(
      detailsWith({ outlets: [profile("file:///data/uri-only", "file:///data/uri-only")] }),
    );

    state.outletEvents(new Asset({ uri: "file:///data/uri-only" })).setExtra({ a: 1 });

    expect(state.report().outlet_events).toHaveLength(1);
  });

  it("returns one accessor for an asset however it is asked for", () => {
    const { state } = producer();

    expect(state.outletEvents(ORDERS)).toBe(state.outletEvents(ORDERS));
    expect(state.outletEvents(ORDERS)).not.toBe(state.outletEvents(CUSTOMERS));
  });

  it("emits one event for each partition key and none for an alias without events", () => {
    const { state } = producer();

    const orders = state.outletEvents(ORDERS);
    orders.setExtra({ rows: 7 });
    orders.addPartitions(["2026-12-01", "2026-12-02"]);
    orders.addPartitions("2026-12-01");
    state.outletEvents(EXPORTS);

    const key = { name: "orders", uri: "file:///data/orders" };
    expect(state.report().outlet_events).toEqual([
      { dest_asset_key: key, extra: { rows: 7 }, partition_key: "2026-12-01" },
      { dest_asset_key: key, extra: { rows: 7 }, partition_key: "2026-12-02" },
    ]);
  });

  it("emits an event with an empty extra for an asset that was asked for and left alone", () => {
    const { state } = producer();

    state.outletEvents(CUSTOMERS);

    expect(state.report().outlet_events).toEqual([
      { dest_asset_key: { name: "customers", uri: "file:///data/customers" }, extra: {} },
    ]);
  });

  it("throws for an asset or an alias that is not an outlet", () => {
    const { state } = producer();

    expect(() => state.outletEvents(new Asset({ name: "other", uri: "file:///x" }))).toThrow(
      'The asset "other" is not an outlet of this task',
    );
    expect(() => state.outletEvents(new AssetAlias({ name: "other_alias" }))).toThrow(
      'The alias "other_alias" is not an outlet of this task',
    );
  });

  it("throws for something that is not an asset", () => {
    const { state } = producer();

    expect(() => state.outletEvents({} as Asset)).toThrow("must be an asset");
    expect(() => state.outletEvents(ORDERS.and(CUSTOMERS) as unknown as Asset)).toThrow(
      "not a condition",
    );
  });

  it("rejects partition keys on an alias, and an alias event on an asset", async () => {
    const { state } = producer();

    expect(() => state.outletEvents(EXPORTS).addPartitions("2026-12-01")).toThrow(
      'not supported on the alias outlet "daily_exports"',
    );
    await expect(state.outletEvents(ORDERS).add(CUSTOMERS)).rejects.toThrow("only for an alias");
  });
});

describe("an alias event", () => {
  function aliasTask(inlets: AssetProfile[] = []) {
    const state = createTaskAssets(
      detailsWith({
        inlets,
        outlets: [
          { name: "daily_exports", type: "AssetAlias" },
          profile("orders", "file:///data/orders"),
        ],
      }),
    );
    const requests = fakeRequests({
      known: [{ name: "stored", uri: "file:///data/stored", extra: { kept: true } }],
    });
    return { state: connected(state, requests), requests };
  }

  it("normalizes the URI of a new destination once and caches it", async () => {
    const { state, requests } = aliasTask();
    const exports = state.outletEvents(EXPORTS);
    const fresh = new Asset({ name: "export_1", uri: "FILE:///data/Exports/1/", extra: { n: 1 } });

    await exports.add(fresh, { rows: 7 });
    await exports.add(fresh, { rows: 8 });

    expect(requests.normalizeAssetUris).toHaveBeenCalledTimes(1);
    expect(requests.normalizeAssetUris).toHaveBeenCalledWith(["FILE:///data/Exports/1/"]);
    const destination = {
      name: "export_1",
      uri: "file:///data/exports/1",
    };
    expect(state.report().outlet_events).toEqual([
      {
        source_alias_name: "daily_exports",
        dest_asset_key: destination,
        dest_asset_extra: { n: 1 },
        extra: { rows: 7 },
      },
      {
        source_alias_name: "daily_exports",
        dest_asset_key: destination,
        dest_asset_extra: { n: 1 },
        extra: { rows: 8 },
      },
    ]);
  });

  it("takes the normalized URI of a destination the run context holds without asking", async () => {
    const { state, requests } = aliasTask();

    await state
      .outletEvents(EXPORTS)
      .add(new Asset({ name: "orders", uri: "FILE:///data/Orders" }));

    expect(requests.normalizeAssetUris).not.toHaveBeenCalled();
    expect(state.report().outlet_events).toEqual([
      expect.objectContaining({ dest_asset_key: { name: "orders", uri: "file:///data/orders" } }),
    ]);
  });

  it("looks a reference up and uses the asset it points at", async () => {
    const { state, requests } = aliasTask();
    const exports = state.outletEvents(EXPORTS);

    await exports.add(Asset.ref({ name: "stored" }));
    await exports.add(Asset.ref({ uri: "file:///data/stored" }));

    expect(requests.getAssetByName).toHaveBeenCalledTimes(1);
    expect(requests.getAssetByUri).not.toHaveBeenCalled();
    expect(state.report().outlet_events).toEqual([
      expect.objectContaining({
        dest_asset_key: { name: "stored", uri: "file:///data/stored" },
        dest_asset_extra: { kept: true },
      }),
      expect.objectContaining({
        dest_asset_key: { name: "stored", uri: "file:///data/stored" },
      }),
    ]);
  });

  it("rejects a reference that points at no asset, and records no event", async () => {
    const { state } = aliasTask();
    const exports = state.outletEvents(EXPORTS);

    await expect(exports.add(Asset.ref({ name: "gone" }))).rejects.toThrow(
      'The reference to the asset named "gone" points at no asset',
    );
    await expect(exports.add(Asset.ref({ uri: "file:///gone" }))).rejects.toThrow(
      'with the URI "file:///gone" points at no asset',
    );
    expect(state.report().outlet_events).toEqual([]);
  });

  it("rejects an alias as the destination, and an extra that is not JSON", async () => {
    const { state } = aliasTask();
    const exports = state.outletEvents(EXPORTS);

    await expect(exports.add(EXPORTS as unknown as Asset)).rejects.toThrow("not an alias");
    await expect(exports.add(ORDERS, { when: new Date() } as never)).rejects.toThrow(
      "which JSON cannot carry",
    );
    await expect(exports.add(ORDERS, [] as never)).rejects.toThrow("must be an object");
  });

  it("fails when the supervisor leaves a URI out of its answer", async () => {
    const { state, requests } = aliasTask();
    requests.normalizeAssetUris.mockResolvedValue({});

    await expect(
      state.outletEvents(EXPORTS).add(new Asset({ name: "new", uri: "file:///new" })),
    ).rejects.toThrow('did not normalize the asset URI "file:///new"');
  });

  it("passes on the error of an invalid URI", async () => {
    const { state, requests } = aliasTask();
    requests.normalizeAssetUris.mockRejectedValue(new Error("Invalid asset URI at position 0"));

    await expect(
      state.outletEvents(EXPORTS).add(new Asset({ name: "new", uri: "file:///new" })),
    ).rejects.toThrow("Invalid asset URI at position 0");
  });
});

describe("the references of a task", () => {
  it("looks up the asset of each reference before the task runs", async () => {
    const state = createTaskAssets(
      detailsWith({
        inlets: [
          { name: "stored", type: "AssetNameRef" },
          { uri: "file:///data/raw", type: "AssetUriRef" },
        ],
        outlets: [{ name: "stored", type: "AssetNameRef" }],
      }),
    );
    const requests = fakeRequests({
      known: [
        { name: "stored", uri: "file:///data/stored" },
        { name: "raw", uri: "file:///data/raw" },
      ],
    });

    await connected(state, requests).prepare();

    expect(requests.getAssetByName).toHaveBeenCalledTimes(1);
    expect(requests.getAssetByUri).toHaveBeenCalledTimes(1);
    expect(requests.validateInletsAndOutlets).toHaveBeenCalledTimes(1);
  });

  it("fails the task when an inlet reference points at no asset", async () => {
    const state = createTaskAssets(
      detailsWith({ inlets: [{ name: "gone", type: "AssetNameRef" }] }),
    );
    const requests = fakeRequests();

    await expect(connected(state, requests).prepare()).rejects.toThrow(
      'The reference to the asset named "gone" points at no asset',
    );
    expect(requests.validateInletsAndOutlets).not.toHaveBeenCalled();
  });

  it("lets an outlet reference that points at no asset pass until the task uses it", async () => {
    const state = createTaskAssets(
      detailsWith({ outlets: [{ name: "gone", type: "AssetNameRef" }] }),
    );
    const requests = fakeRequests();

    await connected(state, requests).prepare();

    expect(() => state.outletEvents(Asset.ref({ name: "gone" }))).toThrow("points at no asset");
    expect(state.report().task_outlets).toEqual([{ name: "gone", type: "AssetNameRef" }]);
  });

  it("records events for an outlet reference under the asset it points at", async () => {
    const state = createTaskAssets(
      detailsWith({
        outlets: [
          { name: "stored", type: "AssetNameRef" },
          { uri: "file:///data/raw", type: "AssetUriRef" },
        ],
      }),
    );
    const requests = fakeRequests({
      known: [
        { name: "stored", uri: "file:///data/stored" },
        { name: "raw", uri: "file:///data/raw" },
      ],
    });
    await connected(state, requests).prepare();

    state.outletEvents(Asset.ref({ name: "stored" })).setExtra({ a: 1 });
    state.outletEvents(Asset.ref({ uri: "file:///data/raw" })).setExtra({ b: 2 });
    state
      .outletEvents(new Asset({ name: "stored", uri: "file:///data/stored" }))
      .addPartitions("p");

    expect(state.report().outlet_events).toEqual([
      {
        dest_asset_key: { name: "stored", uri: "file:///data/stored" },
        extra: { a: 1 },
        partition_key: "p",
      },
      { dest_asset_key: { name: "raw", uri: "file:///data/raw" }, extra: { b: 2 } },
    ]);
  });

  it("takes a declared asset for the reference to it", () => {
    const state = createTaskAssets(
      detailsWith({ outlets: [profile("orders", "file:///data/orders")] }),
    );

    state.outletEvents(Asset.ref({ name: "orders" })).setExtra({ a: 1 });
    state.outletEvents(Asset.ref({ uri: "file:///data/orders" })).setExtra({ b: 2 });

    expect(state.report().outlet_events).toEqual([
      { dest_asset_key: { name: "orders", uri: "file:///data/orders" }, extra: { b: 2 } },
    ]);
  });
});

describe("the check for inactive assets", () => {
  it("asks once, and only for a task that lists assets", async () => {
    const requests = fakeRequests();
    await connected(
      createTaskAssets(detailsWith({ outlets: [profile("orders", "file:///data/orders")] })),
      requests,
    ).prepare();
    await connected(
      createTaskAssets(detailsWith({ inlets: [profile("orders", "file:///data/orders")] })),
      requests,
    ).prepare();
    await connected(
      createTaskAssets(detailsWith({ schedule_assets: [profile("a", "b://c")] })),
      requests,
    ).prepare();

    expect(requests.validateInletsAndOutlets).toHaveBeenCalledTimes(2);
  });

  it("fails with the inactive assets as Python names them", async () => {
    const requests = fakeRequests({
      inactive: [
        profile("orders", "file:///data/orders"),
        { name: "by_name", type: "AssetNameRef" },
        { uri: "file:///data/raw", type: "AssetUriRef" },
      ],
    });
    const state = connected(
      createTaskAssets(detailsWith({ outlets: [profile("orders", "file:///data/orders")] })),
      requests,
    );

    const failure = await state.prepare().catch((error: unknown) => error);

    expect(failure).toBeInstanceOf(InactiveAssetsError);
    expect((failure as Error).message).toBe(
      "Task has the following inactive assets in its inlets or outlets: " +
        "Asset(name='orders', uri='file:///data/orders'), Asset.ref(name='by_name'), " +
        "Asset.ref(uri='file:///data/raw')",
    );
  });

  it("fails when nothing is connected to ask", async () => {
    await expect(
      createTaskAssets(
        detailsWith({ outlets: [profile("orders", "file:///data/orders")] }),
      ).prepare(),
    ).rejects.toThrow("no client is connected");
  });
});

describe("a task of a Dag definition whose run context has no task_assets", () => {
  const declared = {
    inlets: [CUSTOMERS],
    outlets: [new Asset({ name: "orders", uri: "FILE:///data/Orders/" }), EXPORTS],
    schedule: "@daily",
  };

  it("normalizes the declared assets before the task runs", async () => {
    const state = createTaskAssets(detailsWith(), declared);
    const requests = fakeRequests();

    await connected(state, requests).prepare();

    expect(requests.normalizeAssetUris).toHaveBeenCalledTimes(1);
    expect(requests.normalizeAssetUris).toHaveBeenCalledWith([
      "file:///data/customers",
      "FILE:///data/Orders/",
    ]);
    expect(state.report().task_outlets).toEqual([
      { name: "orders", uri: "file:///data/orders", type: "Asset" },
      { name: "daily_exports", type: "AssetAlias" },
    ]);
    state.outletEvents(declared.outlets[0] as Asset).setExtra({ rows: 1 });
    expect(state.report().outlet_events).toEqual([
      { dest_asset_key: { name: "orders", uri: "file:///data/orders" }, extra: { rows: 1 } },
    ]);
  });

  it("normalizes the assets of the schedule too, and a URI is asked once", async () => {
    const state = createTaskAssets(detailsWith(), {
      inlets: [],
      outlets: [],
      schedule: schedules.assetOrTime(
        CUSTOMERS.and(new Asset({ name: "raw", uri: "FILE:///data/Raw" })),
        schedules.cron("0 3 * * *", "UTC"),
      ),
    });
    const requests = fakeRequests();

    await connected(state, requests).prepare();

    expect(requests.normalizeAssetUris).toHaveBeenCalledWith([
      "file:///data/customers",
      "FILE:///data/Raw",
    ]);
    expect(requests.validateInletsAndOutlets).not.toHaveBeenCalled();
  });

  it("uses a normalized URI it already holds for an alias destination", async () => {
    const state = createTaskAssets(detailsWith(), declared);
    const requests = fakeRequests();
    await connected(state, requests).prepare();
    requests.normalizeAssetUris.mockClear();

    await state
      .outletEvents(EXPORTS)
      .add(new Asset({ name: "orders", uri: "FILE:///data/Orders/" }));

    expect(requests.normalizeAssetUris).not.toHaveBeenCalled();
    expect(state.report().outlet_events).toEqual([
      expect.objectContaining({ dest_asset_key: { name: "orders", uri: "file:///data/orders" } }),
    ]);
  });

  it("fails the task when the supervisor rejects a URI", async () => {
    const state = createTaskAssets(detailsWith(), declared);
    const requests = fakeRequests();
    requests.normalizeAssetUris.mockRejectedValue(new Error("Invalid asset URI at position 1"));

    await expect(connected(state, requests).prepare()).rejects.toThrow("position 1");
  });

  it("asks nothing when there is no URI to normalize", async () => {
    const state = createTaskAssets(detailsWith(), {
      inlets: [],
      outlets: [EXPORTS],
      schedule: "@daily",
    });
    const requests = fakeRequests();

    await connected(state, requests).prepare();

    expect(requests.normalizeAssetUris).not.toHaveBeenCalled();
  });

  it("gives a stub TaskHandler no assets", async () => {
    const state = createTaskAssets(detailsWith());
    const requests = fakeRequests();

    await connected(state, requests).prepare();

    expect(requests.normalizeAssetUris).not.toHaveBeenCalled();
    expect(() => state.outletEvents(ORDERS)).toThrow("is not an outlet of this task");
  });
});

describe("inletTarget", () => {
  const known = [
    { name: "stored", uri: "file:///data/stored" },
    { name: "raw", uri: "file:///data/raw" },
  ];

  async function prepared(inlets: AssetProfile[]) {
    const state = createTaskAssets(detailsWith({ inlets }));
    await connected(state, fakeRequests({ known })).prepare();
    return state;
  }

  it("names an inlet asset by its name and URI", async () => {
    const state = await prepared([profile("orders", "file:///data/orders")]);

    expect(state.inletTarget(ORDERS)).toEqual({
      kind: "asset",
      name: "orders",
      uri: "file:///data/orders",
    });
  });

  it("takes the normalized URI of the inlet, not the one the author wrote", async () => {
    const state = await prepared([profile("customers", "file:///data/customers")]);

    expect(
      state.inletTarget(new Asset({ name: "customers", uri: "FILE:///data/Customers/" })),
    ).toEqual({ kind: "asset", name: "customers", uri: "file:///data/customers" });
  });

  it("names an inlet alias by its name", async () => {
    const state = await prepared([{ name: "daily_exports", type: "AssetAlias" }]);

    expect(state.inletTarget(EXPORTS)).toEqual({ kind: "alias", name: "daily_exports" });
  });

  it("finds the asset an inlet reference points at, whichever way it is asked for", async () => {
    const state = await prepared([
      { name: "stored", type: "AssetNameRef" },
      { uri: "file:///data/raw", type: "AssetUriRef" },
    ]);

    const stored = { kind: "asset", name: "stored", uri: "file:///data/stored" };
    const raw = { kind: "asset", name: "raw", uri: "file:///data/raw" };
    expect(state.inletTarget(Asset.ref({ name: "stored" }))).toEqual(stored);
    expect(state.inletTarget(Asset.ref({ uri: "file:///data/stored" }))).toEqual(stored);
    expect(state.inletTarget(new Asset({ name: "stored", uri: "file:///data/stored" }))).toEqual(
      stored,
    );
    expect(state.inletTarget(Asset.ref({ name: "raw" }))).toEqual(raw);
  });

  it("takes a reference to a declared asset without a request", () => {
    const state = createTaskAssets(
      detailsWith({ inlets: [profile("orders", "file:///data/orders")] }),
    );

    expect(state.inletTarget(Asset.ref({ uri: "file:///data/orders" }))).toEqual({
      kind: "asset",
      name: "orders",
      uri: "file:///data/orders",
    });
  });

  it.each([
    ["an asset that is not an inlet", CUSTOMERS, 'The asset "customers" is not an inlet'],
    ["an alias that is not an inlet", EXPORTS, 'The alias "daily_exports" is not an inlet'],
    [
      "a reference to an asset that is not an inlet",
      Asset.ref({ name: "raw" }),
      'The reference to the asset named "raw" is not an inlet',
    ],
    [
      "a reference by URI to one that is not an inlet",
      Asset.ref({ uri: "file:///data/raw" }),
      "is not an inlet of this task",
    ],
  ])("throws for %s", async (_what, wanted, message) => {
    const state = await prepared([profile("orders", "file:///data/orders")]);

    expect(() => state.inletTarget(wanted)).toThrow(message);
  });

  it("does not take an outlet for an inlet", () => {
    const state = createTaskAssets(
      detailsWith({ outlets: [profile("orders", "file:///data/orders")] }),
    );

    expect(() => state.inletTarget(ORDERS)).toThrow("is not an inlet of this task");
  });

  it("does not take a condition or something that is not an asset", async () => {
    const state = await prepared([profile("orders", "file:///data/orders")]);

    expect(() => state.inletTarget(ORDERS.and(CUSTOMERS) as unknown as Asset)).toThrow(
      "not a condition",
    );
    expect(() => state.inletTarget({} as Asset)).toThrow("must be an asset");
  });

  it("matches the declared inlets of a Dag definition once their URIs are normalized", async () => {
    const state = createTaskAssets(detailsWith(), {
      inlets: [new Asset({ name: "orders", uri: "FILE:///data/Orders/" })],
      outlets: [],
      schedule: "@daily",
    });
    await connected(state, fakeRequests()).prepare();

    expect(state.inletTarget(new Asset({ name: "orders", uri: "FILE:///data/Orders/" }))).toEqual({
      kind: "asset",
      name: "orders",
      uri: "file:///data/orders",
    });
  });
});

describe("stateStoreTarget", () => {
  function stateOf(task: { inlets?: AssetProfile[]; outlets?: AssetProfile[] }) {
    return createTaskAssets(detailsWith(task));
  }

  it.each([
    ["an inlet", { inlets: [profile("orders", "file:///data/orders")] }],
    ["an outlet", { outlets: [profile("orders", "file:///data/orders")] }],
    ["an inlet reference by name", { inlets: [{ name: "orders", type: "AssetNameRef" as const }] }],
    [
      "an outlet reference by name",
      { outlets: [{ name: "orders", type: "AssetNameRef" as const }] },
    ],
  ])("names %s by its name", (_what, task) => {
    const state = stateOf(task);

    expect(state.stateStoreTarget(ORDERS)).toEqual({ kind: "name", name: "orders" });
    expect(state.stateStoreTarget(Asset.ref({ name: "orders" }))).toEqual({
      kind: "name",
      name: "orders",
    });
  });

  it("names an asset by its name whatever URI the author wrote", () => {
    const state = stateOf({ inlets: [profile("customers", "file:///data/customers")] });

    expect(
      state.stateStoreTarget(new Asset({ name: "customers", uri: "FILE:///data/Customers/" })),
    ).toEqual({ kind: "name", name: "customers" });
  });

  it.each([
    ["an inlet", { inlets: [{ uri: "file:///data/raw", type: "AssetUriRef" as const }] }],
    ["an outlet", { outlets: [{ uri: "file:///data/raw", type: "AssetUriRef" as const }] }],
  ])("names a reference by URI by the URI it was declared with, for %s", (_what, task) => {
    expect(stateOf(task).stateStoreTarget(Asset.ref({ uri: "file:///data/raw" }))).toEqual({
      kind: "uri",
      uri: "file:///data/raw",
    });
  });

  it("finds an inlet and an outlet that are the same asset", () => {
    const state = stateOf({
      inlets: [profile("orders", "file:///data/orders")],
      outlets: [profile("orders", "file:///data/orders")],
    });

    expect(state.stateStoreTarget(ORDERS)).toEqual({ kind: "name", name: "orders" });
  });

  it.each([
    ["an asset that is neither", CUSTOMERS, 'The asset "customers" is neither an inlet'],
    [
      "a reference by name to one that is neither",
      Asset.ref({ name: "raw" }),
      'The reference to the asset named "raw" is neither an inlet',
    ],
    [
      "a reference by URI to one that is neither",
      Asset.ref({ uri: "file:///data/other" }),
      "is neither an inlet nor an outlet of this task",
    ],
    [
      "a reference by URI to an asset that is declared by name",
      Asset.ref({ uri: "file:///data/orders" }),
      "is neither an inlet nor an outlet of this task",
    ],
    [
      "an asset that is declared by URI reference",
      new Asset({ name: "raw", uri: "file:///data/raw" }),
      'The asset "raw" is neither an inlet',
    ],
  ])("throws for %s", (_what, wanted, message) => {
    const state = stateOf({
      inlets: [profile("orders", "file:///data/orders")],
      outlets: [{ uri: "file:///data/raw", type: "AssetUriRef" }],
    });

    expect(() => state.stateStoreTarget(wanted)).toThrow(message);
  });

  it("rejects an alias, even one the task declares", () => {
    const state = stateOf({
      inlets: [{ name: "daily_exports", type: "AssetAlias" }],
      outlets: [{ name: "daily_exports", type: "AssetAlias" }],
    });

    expect(() => state.stateStoreTarget(EXPORTS)).toThrow(TypeError);
    expect(() => state.stateStoreTarget(EXPORTS)).toThrow("not an alias");
  });

  it("does not take a condition or something that is not an asset", () => {
    const state = stateOf({ inlets: [profile("orders", "file:///data/orders")] });

    expect(() => state.stateStoreTarget(ORDERS.and(CUSTOMERS) as unknown as Asset)).toThrow(
      "not a condition",
    );
    expect(() => state.stateStoreTarget({} as Asset)).toThrow("must be an asset");
  });

  it("matches the declared assets of a Dag definition whose run context has no task_assets", () => {
    const state = createTaskAssets(detailsWith(), {
      inlets: [new Asset({ name: "orders", uri: "FILE:///data/Orders/" })],
      outlets: [Asset.ref({ uri: "file:///data/raw" })],
      schedule: "@daily",
    });

    expect(state.stateStoreTarget(ORDERS)).toEqual({ kind: "name", name: "orders" });
    expect(state.stateStoreTarget(Asset.ref({ uri: "file:///data/raw" }))).toEqual({
      kind: "uri",
      uri: "file:///data/raw",
    });
  });
});

describe("triggeringAssetEvents", () => {
  function consumed(
    name: string,
    uri: string,
    options: {
      extra?: object;
      aliases?: string[];
      partition?: string | null;
      timestamp?: string;
    } = {},
  ) {
    return {
      asset: { name, uri, extra: { owner: "sales" } },
      extra: options.extra ?? {},
      source_task_id: "produce",
      source_dag_id: "producer",
      source_run_id: "r1",
      source_map_index: -1,
      source_aliases: (options.aliases ?? []).map((alias) => ({ name: alias })),
      timestamp: options.timestamp ?? "2026-12-01T00:00:00Z",
      partition_key: options.partition ?? null,
    };
  }

  const EVENTS = [
    consumed("orders", "file:///data/orders", { extra: { rows: 42 }, partition: "2026-12-01" }),
    consumed("customers", "file:///data/customers"),
    consumed("orders", "file:///data/orders", { extra: { rows: 7 }, aliases: ["daily_exports"] }),
  ];

  const stateOf = () => createTaskAssets(detailsWith({}, EVENTS));

  it("reads an event as the task sees it", () => {
    const [first] = stateOf().triggeringAssetEvents(ORDERS);

    expect(first).toEqual({
      timestamp: new Date("2026-12-01T00:00:00Z"),
      extra: { rows: 42 },
      asset: { name: "orders", uri: "file:///data/orders", extra: { owner: "sales" } },
      sourceDagId: "producer",
      sourceTaskId: "produce",
      sourceRunId: "r1",
      sourceMapIndex: -1,
      sourceAliases: [],
      partitionKey: "2026-12-01",
    });
  });

  it("answers the events of an asset in the order the run context lists them", () => {
    const events = stateOf().triggeringAssetEvents(ORDERS);

    expect(events.map((event) => event.extra)).toEqual([{ rows: 42 }, { rows: 7 }]);
  });

  it("answers the events that came through an alias, and the aliases they came through", () => {
    const events = stateOf().triggeringAssetEvents(EXPORTS);

    expect(events.map((event) => event.extra)).toEqual([{ rows: 7 }]);
    expect(events[0]!.sourceAliases).toEqual(["daily_exports"]);
  });

  it("answers an empty list for an asset or an alias with no events, and for a run with none", () => {
    const state = stateOf();

    expect(state.triggeringAssetEvents(new Asset({ name: "other", uri: "file:///x" }))).toEqual([]);
    expect(state.triggeringAssetEvents(new AssetAlias({ name: "other_alias" }))).toEqual([]);

    const manual = createTaskAssets(detailsWith({}));
    expect(manual.triggeringAssetEvents(ORDERS)).toEqual([]);
    expect(manual.triggeringAssetEvents(EXPORTS)).toEqual([]);
  });

  it("matches a reference with the asset of each event, by name or by URI", () => {
    const state = stateOf();

    expect(state.triggeringAssetEvents(Asset.ref({ name: "orders" }))).toHaveLength(2);
    expect(state.triggeringAssetEvents(Asset.ref({ uri: "file:///data/customers" }))).toHaveLength(
      1,
    );
    expect(state.triggeringAssetEvents(Asset.ref({ name: "unknown" }))).toEqual([]);
  });

  it("reads the events of an asset the task does not declare", () => {
    const state = createTaskAssets(
      detailsWith({ schedule_assets: [profile("customers", "file:///data/customers")] }, EVENTS),
    );

    expect(state.triggeringAssetEvents(CUSTOMERS)).toHaveLength(1);
  });

  it("matches an asset by the normalized URI of the declared one", async () => {
    const state = createTaskAssets(
      detailsWith(undefined, [consumed("customers", "file:///data/customers")]),
      {
        inlets: [],
        outlets: [],
        schedule: schedules.assetOrTime(
          new Asset({ name: "customers", uri: "FILE:///data/Customers/" }),
          schedules.cron("0 3 * * *", "UTC"),
        ),
      },
    );
    await connected(state, fakeRequests()).prepare();

    expect(
      state.triggeringAssetEvents(new Asset({ name: "customers", uri: "FILE:///data/Customers/" })),
    ).toHaveLength(1);
  });

  it("does not match an asset of the same name at another URI", () => {
    const state = stateOf();

    expect(
      state.triggeringAssetEvents(new Asset({ name: "orders", uri: "file:///data/other" })),
    ).toEqual([]);
  });

  it("throws for a declared reference that points at no asset", async () => {
    const state = createTaskAssets(
      detailsWith({ outlets: [{ name: "gone", type: "AssetNameRef" }] }, EVENTS),
    );
    await connected(state, fakeRequests()).prepare();

    expect(() => state.triggeringAssetEvents(Asset.ref({ name: "gone" }))).toThrow(
      'The reference to the asset named "gone" points at no asset',
    );
  });

  it("answers the same events on every call, and nothing can change them", () => {
    const state = stateOf();

    const [first] = state.triggeringAssetEvents(ORDERS);

    expect(state.triggeringAssetEvents(ORDERS)[0]).toBe(first);
    expect(Object.isFrozen(first)).toBe(true);
    expect(Object.isFrozen(first!.sourceAliases)).toBe(true);
  });

  it("fails when the timestamp of an event cannot be read", () => {
    const state = createTaskAssets(
      detailsWith({}, [consumed("orders", "file:///data/orders", { timestamp: "yesterday" })]),
    );

    expect(() => state.triggeringAssetEvents(ORDERS)).toThrow(
      "the timestamp of a triggering asset event is not a date-time",
    );
  });

  it("does not take a condition or something that is not an asset", () => {
    const state = stateOf();

    expect(() => state.triggeringAssetEvents(ORDERS.or(CUSTOMERS) as unknown as Asset)).toThrow(
      "not a condition",
    );
    expect(() => state.triggeringAssetEvents(undefined as never)).toThrow("must be an asset");
  });
});
