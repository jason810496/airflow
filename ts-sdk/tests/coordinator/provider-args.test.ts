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

import { decodeProviderKwargs, readDateTime } from "../../src/coordinator/provider-args.js";
import { ArgBindingFailure } from "../../src/coordinator/mapped-args.js";

const params = {
  bucketName: { name: "bucket_name", required: true },
  region: { name: "region_name" },
  since: { name: "since", format: "date-time" as const },
};

describe("decodeProviderKwargs", () => {
  it("maps the TypeScript name of each argument to its Python name", () => {
    const { argNames } = decodeProviderKwargs({ className: "ReadOperator", kwargs: [] }, params);

    expect(Object.fromEntries(argNames)).toEqual({
      bucketName: "bucket_name",
      region: "region_name",
      since: "since",
    });
  });

  it("hands back the bindings it was given", () => {
    const kwargs = [{ name: "bucket_name", kind: "literal", value: "b" }] as const;

    const { bindings } = decodeProviderKwargs(
      { className: "ReadOperator", kwargs: [...kwargs] },
      params,
    );

    expect(bindings).toEqual(kwargs);
  });

  it("refuses a binding that names no argument, without a retry, and lists what the operator takes", () => {
    const decode = () =>
      decodeProviderKwargs(
        { className: "ReadOperator", kwargs: [{ name: "zone", kind: "literal", value: "eu" }] },
        params,
      );

    expect(decode).toThrow(ArgBindingFailure);
    expect(decode).toThrow(
      'Argument "zone" is not a parameter of ReadOperator; it takes bucket_name, region_name, since',
    );
    try {
      decode();
    } catch (err) {
      expect((err as ArgBindingFailure).outcome).toBe("fail_without_retry");
    }
  });

  it("refuses a binding that has no name", () => {
    expect(() =>
      decodeProviderKwargs(
        { className: "ReadOperator", kwargs: [{ kind: "kwargs" }] as never },
        params,
      ),
    ).toThrow('Argument "(unnamed)" is not a parameter of ReadOperator');
  });

  it("says an operator that takes no argument takes none", () => {
    expect(() =>
      decodeProviderKwargs(
        { className: "PingOperator", kwargs: [{ name: "x", kind: "literal", value: 1 }] },
        {},
      ),
    ).toThrow("it takes none");
  });
});

describe("readDateTime", () => {
  it.each([
    ["a UTC instant", "2026-12-01T08:30:00Z", "2026-12-01T08:30:00.000Z"],
    ["what Date.toISOString writes", "2026-12-01T08:30:00.250Z", "2026-12-01T08:30:00.250Z"],
    [
      "what Python writes for an aware datetime",
      "2026-12-01T08:30:00+00:00",
      "2026-12-01T08:30:00.000Z",
    ],
    ["microseconds", "2026-12-01T08:30:00.123456+00:00", "2026-12-01T08:30:00.123Z"],
    ["a positive offset", "2026-12-01T08:30:00+05:30", "2026-12-01T03:00:00.000Z"],
    ["a negative offset", "2026-12-01T08:30:00-08:00", "2026-12-01T16:30:00.000Z"],
    ["an offset without a colon", "2026-12-01T08:30:00+0530", "2026-12-01T03:00:00.000Z"],
    ["an offset of hours only", "2026-12-01T08:30:00+02", "2026-12-01T06:30:00.000Z"],
    ["a naive datetime, which is UTC", "2026-12-01T08:30:00", "2026-12-01T08:30:00.000Z"],
    ["a space for the T", "2026-12-01 08:30:00+00:00", "2026-12-01T08:30:00.000Z"],
    ["a lowercase t and z", "2026-12-01t08:30:00z", "2026-12-01T08:30:00.000Z"],
    ["no seconds", "2026-12-01T08:30Z", "2026-12-01T08:30:00.000Z"],
  ])("reads %s", (_label, text, iso) => {
    expect(readDateTime("since", text)?.toISOString()).toBe(iso);
  });

  it("passes a Date, null and undefined as they are", () => {
    const date = new Date(0);

    expect(readDateTime("since", date)).toBe(date);
    expect(readDateTime("since", null)).toBeNull();
    expect(readDateTime("since", undefined)).toBeUndefined();
  });

  it.each([
    ["text that is not a date", "yesterday"],
    ["a date without a time", "2026-12-01"],
    ["a month that does not exist", "2026-13-01T00:00:00Z"],
    ["a number", 1_700_000_000],
    ["an object", { year: 2026 }],
  ])("refuses %s, without a retry, and names the argument", (_label, value) => {
    const read = () => readDateTime("since", value);

    expect(read).toThrow(ArgBindingFailure);
    expect(read).toThrow(
      `Argument "since" takes a date-time, but was given ${JSON.stringify(value)}`,
    );
  });
});
