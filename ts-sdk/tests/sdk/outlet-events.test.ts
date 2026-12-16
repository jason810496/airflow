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

import { Asset } from "../../src/sdk/assets.js";
import { OutletEventRecorder, type ResolvedAsset } from "../../src/sdk/outlet-events.js";

const resolveDestination = vi.fn(async (): Promise<ResolvedAsset> => ({
  name: "n",
  uri: "file:///n",
  extra: {},
}));

function assetRecorder(): OutletEventRecorder {
  return new OutletEventRecorder(
    { kind: "asset", name: "orders", uri: "file:///orders" },
    resolveDestination,
  );
}

describe("OutletEventRecorder", () => {
  it("starts with no extra, no partition keys and no alias events", () => {
    const recorder = assetRecorder();

    expect(recorder.extra).toEqual({});
    expect(recorder.partitionKeys).toEqual([]);
    expect(recorder.aliasEvents).toEqual([]);
  });

  describe("setExtra", () => {
    it("replaces what was set before", () => {
      const recorder = assetRecorder();

      recorder.setExtra({ a: 1 });
      recorder.setExtra({ b: [1, { c: null }] });

      expect(recorder.extra).toEqual({ b: [1, { c: null }] });
    });

    it("keeps a copy, so a later change of the argument does not leak in", () => {
      const recorder = assetRecorder();
      const extra = { rows: { n: 1 } };

      recorder.setExtra(extra);
      extra.rows.n = 2;

      expect(recorder.extra).toEqual({ rows: { n: 1 } });
    });

    it.each([[null], [[1]], ["text"], [new Date()]])(
      "rejects %j, which is not an object",
      (value) => {
        expect(() => assetRecorder().setExtra(value as never)).toThrow("must be an object");
      },
    );

    it("rejects a value JSON cannot carry, naming where it is", () => {
      expect(() => assetRecorder().setExtra({ a: { when: new Date() } } as never)).toThrow(
        "holds a Date at a.when",
      );
      expect(() => assetRecorder().setExtra({ n: Number.NaN })).toThrow("JSON cannot carry");
    });
  });

  describe("addPartitions", () => {
    it("takes one key or a list, keeps the order and drops a repeat", () => {
      const recorder = assetRecorder();

      recorder.addPartitions("b");
      recorder.addPartitions(["a", "b", "c"]);

      expect(recorder.partitionKeys).toEqual(["b", "a", "c"]);
    });

    it("accepts a key of 250 characters, counting code points", () => {
      const recorder = assetRecorder();

      recorder.addPartitions(["x".repeat(250), "\u{1F600}".repeat(250)]);

      expect(recorder.partitionKeys).toHaveLength(2);
    });

    it.each([
      ["x".repeat(251), "at most 250 characters, got 251"],
      ["\u{1F600}".repeat(251), "at most 250 characters, got 251"],
      ["", "must not be empty or only whitespace"],
      ["  \t", "must not be empty or only whitespace"],
    ])("rejects the key %j", (key, message) => {
      expect(() => assetRecorder().addPartitions(key)).toThrow(message);
    });

    it("adds none of a list that holds a bad key", () => {
      const recorder = assetRecorder();

      expect(() => recorder.addPartitions(["ok", " "])).toThrow(RangeError);

      expect(recorder.partitionKeys).toEqual([]);
    });

    it.each([[1], [null], [{}], [["a", 2]]])(
      "rejects %j, which is not a string or strings",
      (keys) => {
        expect(() => assetRecorder().addPartitions(keys as never)).toThrow(TypeError);
      },
    );

    it("rejects an alias outlet", () => {
      const recorder = new OutletEventRecorder(
        { kind: "alias", name: "exports" },
        resolveDestination,
      );

      expect(() => recorder.addPartitions("p")).toThrow(
        'not supported on the alias outlet "exports"',
      );
    });
  });

  describe("add", () => {
    const alias = () =>
      new OutletEventRecorder({ kind: "alias", name: "exports" }, resolveDestination);

    it("records the event with the destination the resolver answered", async () => {
      const recorder = alias();
      const asset = new Asset({ name: "n", uri: "file:///n" });

      await recorder.add(asset, { rows: 1 });

      expect(resolveDestination).toHaveBeenLastCalledWith(asset);
      expect(recorder.aliasEvents).toEqual([
        { destination: { name: "n", uri: "file:///n", extra: {} }, extra: { rows: 1 } },
      ]);
    });

    it("records an empty extra when none is given", async () => {
      const recorder = alias();

      await recorder.add(new Asset({ name: "n" }));

      expect(recorder.aliasEvents[0]?.extra).toEqual({});
    });

    it("records nothing when the destination cannot be resolved", async () => {
      const recorder = new OutletEventRecorder({ kind: "alias", name: "exports" }, async () => {
        throw new Error("no such asset");
      });

      await expect(recorder.add(new Asset({ name: "n" }))).rejects.toThrow("no such asset");
      expect(recorder.aliasEvents).toEqual([]);
    });

    it("rejects on an asset outlet", async () => {
      await expect(assetRecorder().add(new Asset({ name: "n" }))).rejects.toThrow(
        'only for an alias outlet, but this outlet is the asset "orders"',
      );
    });
  });
});
