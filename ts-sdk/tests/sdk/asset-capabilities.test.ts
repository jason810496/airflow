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
import { parse } from "yaml";

import { createTaskAssets } from "../../src/coordinator/assets.js";
import type { StartupDetails } from "../../src/coordinator/protocol.js";
import { Asset, AssetAlias, AssetRef, AssetWatcher } from "../../src/sdk/assets.js";
import { timetableRef, triggerRef } from "../../src/sdk/python.js";
import * as schedules from "../../src/sdk/schedules.js";
import { hasTimetableBrand } from "../../src/sdk/timetable.js";

interface Capability {
  supported: boolean;
  since?: string;
  sdk_version?: string;
}

type Capabilities = Record<string, Capability | Record<string, Capability>>;

const manifest = parse(
  readFileSync(fileURLToPath(new URL("../../capabilities.yaml", import.meta.url)), "utf8"),
) as { capabilities: Capabilities };

const SINCE = { supported: true, since: "3.5.0", sdk_version: "1.1.0" };

const orders = new Asset({ name: "orders", uri: "file:///data/orders" });

function startup(): StartupDetails {
  return {
    ti_context: {
      task_assets: {
        inlets: [{ name: "orders", uri: "file:///data/orders", type: "Asset" }],
        outlets: [{ name: "orders", uri: "file:///data/orders", type: "Asset" }],
      },
      dag_run: { consumed_asset_events: [] },
    },
  } as unknown as StartupDetails;
}

describe("the asset capabilities", () => {
  it("are supported since 3.5.0 for the runtime and for a Dag definition", () => {
    for (const name of [
      "timetable",
      "asset-definition",
      "asset-scheduling",
      "asset-state-store",
      "asset-event-emit",
      "asset-event-read",
    ]) {
      expect(manifest.capabilities[name], name).toMatchObject(SINCE);
    }
  });

  it("are supported since 3.5.0 in both authoring modes for inlets and outlets", () => {
    expect(manifest.capabilities["asset-inlets-outlets"]).toMatchObject({
      "dag-definition": SINCE,
      "stub-task-handler": SINCE,
    });
  });

  it("rest on classes and schedule builders that the package exports", () => {
    const trigger = triggerRef("airflow.providers.standard.triggers.file.FileDeleteTrigger");

    expect(new AssetAlias({ name: "exports" })).toBeInstanceOf(AssetAlias);
    expect(Asset.ref({ name: "orders" })).toBeInstanceOf(AssetRef);
    expect(new AssetWatcher({ name: "incoming", trigger })).toBeInstanceOf(AssetWatcher);
    for (const timetable of [
      schedules.asset(orders),
      schedules.assetOrTime(orders, schedules.cron("0 3 * * *", "UTC")),
      schedules.assetAndTime(orders, schedules.cron("0 3 * * *", "UTC")),
      schedules.partitionedAsset(orders),
      timetableRef("plugin.WorkdayTimetable"),
    ]) {
      expect(hasTimetableBrand(timetable)).toBe(true);
    }
  });

  it("rest on the accessors a task has for the assets in its run context", () => {
    const state = createTaskAssets(startup());

    expect(state.outletEvents(orders)).toHaveProperty("setExtra");
    expect(state.inletTarget(orders)).toEqual({
      kind: "asset",
      name: "orders",
      uri: "file:///data/orders",
    });
    expect(state.stateStoreTarget(orders)).toEqual({ kind: "name", name: "orders" });
    expect(state.triggeringAssetEvents(orders)).toEqual([]);
  });
});
