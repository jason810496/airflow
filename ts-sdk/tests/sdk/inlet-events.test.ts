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

import type { AssetEvent } from "../../src/sdk/client-types.js";
import {
  InletEventsAccessor,
  type InletEventFetch,
  type InletTarget,
} from "../../src/sdk/inlet-events.js";

const ORDERS: InletTarget = { kind: "asset", name: "orders", uri: "file:///data/orders" };
const EXPORTS: InletTarget = { kind: "alias", name: "daily_exports" };

function event(id: number): AssetEvent {
  return {
    id,
    timestamp: new Date("2026-12-01T00:00:00Z"),
    extra: { rows: id },
    asset: { name: "orders", uri: "file:///data/orders", group: "asset", extra: null },
    sourceDagId: "producer",
    sourceTaskId: "produce",
    sourceRunId: "r1",
    sourceMapIndex: -1,
    partitionKey: null,
  };
}

function accessor(target: InletTarget = ORDERS, events: AssetEvent[] = []) {
  const fetch = vi.fn<InletEventFetch>(async () => events);
  return { accessor: new InletEventsAccessor(target, fetch), fetch };
}

describe("InletEventsAccessor.query", () => {
  it("asks for every event, oldest first, when it has no filter", async () => {
    const { accessor: events, fetch } = accessor(ORDERS, [event(1), event(2)]);

    expect((await events.query()).map((e) => e.id)).toEqual([1, 2]);

    expect(fetch).toHaveBeenCalledExactlyOnceWith(ORDERS, { ascending: true });
  });

  it("maps each filter to the field of the request", async () => {
    const { accessor: events, fetch } = accessor();

    await events.query({
      after: "2026-12-01T00:00:00+01:00",
      before: new Date("2026-12-31T00:00:00Z"),
      ascending: false,
      limit: 5,
      partitionKey: "2026-12-01",
      partitionKeyPattern: "^2026-12-.*$",
      extra: { rows: "42", owner: "sales" },
    });

    expect(fetch).toHaveBeenCalledExactlyOnceWith(ORDERS, {
      after: "2026-12-01T00:00:00+01:00",
      before: "2026-12-31T00:00:00.000Z",
      ascending: false,
      limit: 5,
      partition_key: "2026-12-01",
      partition_key_regexp_pattern: "^2026-12-.*$",
      extra: { rows: "42", owner: "sales" },
    });
  });

  it("keeps the precision of a time given as a string", async () => {
    const { accessor: events, fetch } = accessor();

    await events.query({ after: "2026-12-01T00:00:00.123456Z" });

    expect(fetch.mock.calls[0]![1].after).toBe("2026-12-01T00:00:00.123456Z");
  });

  it("leaves out a filter set to undefined and an empty extra", async () => {
    const { accessor: events, fetch } = accessor();

    await events.query({ after: undefined, limit: undefined, partitionKey: undefined, extra: {} });

    expect(fetch).toHaveBeenCalledExactlyOnceWith(ORDERS, { ascending: true });
  });

  it.each([
    ["a time with no offset", { after: "2026-12-01T00:00:00" }, RangeError, "with an offset"],
    ["a date with no time", { before: "2026-12-01" }, RangeError, "with an offset"],
    ["a day that does not exist", { after: "2026-02-30T00:00:00Z" }, RangeError, "with an offset"],
    ["an invalid Date", { after: new Date(Number.NaN) }, RangeError, "cannot hold"],
    ["a time that is a number", { before: 1_764_000_000 }, TypeError, "Date or an ISO 8601"],
    ["an ascending that is not a boolean", { ascending: "yes" }, TypeError, "must be a boolean"],
    ["a limit that is a string", { limit: "5" }, TypeError, "limit must be a number"],
    ["a limit of zero", { limit: 0 }, RangeError, "at least 1"],
    ["a limit that is not whole", { limit: 1.5 }, RangeError, "whole number"],
    ["a partition key that is a number", { partitionKey: 7 }, TypeError, "partitionKey must be"],
    ["a pattern that is a number", { partitionKeyPattern: 7 }, TypeError, "partitionKeyPattern"],
    ["an extra that is not an object", { extra: "rows=42" }, TypeError, "object of strings"],
    ["an extra value that is a number", { extra: { rows: 42 } }, TypeError, 'extra "rows"'],
    ["an extra key with an equals sign", { extra: { "a=b": "1" } }, RangeError, 'holds an "="'],
    ["a filter it does not have", { partition_key: "x" }, TypeError, 'no "partition_key" filter'],
  ] as const)("rejects %s", async (_what, params, error, message) => {
    const { accessor: events, fetch } = accessor();

    const rejected = events.query(params as never);

    await expect(rejected).rejects.toBeInstanceOf(error);
    await expect(rejected).rejects.toThrowError(message);
    expect(fetch).not.toHaveBeenCalled();
  });

  it("rejects params that are not an object", async () => {
    const { accessor: events } = accessor();

    await expect(events.query(null as never)).rejects.toThrowError("takes an object of filters");
  });

  it("passes on what the fetch rejects with", async () => {
    const events = new InletEventsAccessor(ORDERS, async () => {
      throw new Error("GetAssetEventByAsset failed: API_SERVER_ERROR");
    });

    await expect(events.query()).rejects.toThrowError("API_SERVER_ERROR");
  });
});

describe("InletEventsAccessor.first and last", () => {
  it("asks for one event, oldest first, and answers it", async () => {
    const { accessor: events, fetch } = accessor(ORDERS, [event(1)]);

    expect((await events.first({ partitionKey: "2026-12-01" }))?.id).toBe(1);

    expect(fetch).toHaveBeenCalledExactlyOnceWith(ORDERS, {
      ascending: true,
      limit: 1,
      partition_key: "2026-12-01",
    });
  });

  it("asks for one event, newest first, and answers it", async () => {
    const { accessor: events, fetch } = accessor(EXPORTS, [event(9)]);

    expect((await events.last({ extra: { rows: "9" } }))?.id).toBe(9);

    expect(fetch).toHaveBeenCalledExactlyOnceWith(EXPORTS, {
      ascending: false,
      limit: 1,
      extra: { rows: "9" },
    });
  });

  it.each(["first", "last"] as const)(
    "answers null from %s when no event matches",
    async (method) => {
      const { accessor: events } = accessor();

      expect(await events[method]()).toBeNull();
    },
  );

  it.each(["first", "last"] as const)(
    "rejects a limit or an order given to %s, which it sets itself",
    async (method) => {
      const { accessor: events, fetch } = accessor();

      await expect(events[method]({ limit: 3 } as never)).rejects.toThrowError('no "limit" filter');
      await expect(events[method]({ ascending: true } as never)).rejects.toThrowError(
        'no "ascending" filter',
      );
      expect(fetch).not.toHaveBeenCalled();
    },
  );

  it("checks the filter the same way query does", async () => {
    const { accessor: events } = accessor();

    await expect(events.first({ after: "2026-12-01T00:00:00" })).rejects.toThrowError(
      "first() after must be an ISO 8601",
    );
  });
});
