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

function detailsWith(taskAssets?: {
  inlets?: AssetProfile[];
  outlets?: AssetProfile[];
  schedule_assets?: AssetProfile[];
}): StartupDetails {
  return {
    ti_context: taskAssets === undefined ? {} : { task_assets: taskAssets },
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
