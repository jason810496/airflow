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
import * as schedules from "../../src/sdk/schedules.js";
import { hasTimetableBrand, timetableParseForm } from "../../src/sdk/timetable.js";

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
