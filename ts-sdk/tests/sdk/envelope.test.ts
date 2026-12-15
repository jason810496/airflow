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

import type { JsonValue } from "../../src/sdk/client-types.js";
import { decodeEnvelopes } from "../../src/sdk/envelope.js";
import { ObjectStoragePath } from "../../src/sdk/object-storage-path.js";

const PATH_ENVELOPE = {
  __classname__: "airflow.sdk.io.path.ObjectStoragePath",
  __version__: 1,
  __data__: { path: "s3://aws_default@bucket/a.json", conn_id: "aws_default", kwargs: {} },
};

describe("decodeEnvelopes", () => {
  it("replaces a path envelope with an ObjectStoragePath", () => {
    const decoded = decodeEnvelopes(PATH_ENVELOPE);

    expect(decoded).toBeInstanceOf(ObjectStoragePath);
    expect(String(decoded)).toBe("s3://aws_default@bucket/a.json");
  });

  it("replaces one at any depth", () => {
    const decoded = decodeEnvelopes({ files: [PATH_ENVELOPE, { inner: PATH_ENVELOPE }], n: 1 }) as {
      files: [unknown, { inner: unknown }];
      n: number;
    };

    expect(decoded.files[0]).toBeInstanceOf(ObjectStoragePath);
    expect(decoded.files[1].inner).toBeInstanceOf(ObjectStoragePath);
    expect(decoded.n).toBe(1);
  });

  it("leaves an envelope of an unknown class as the plain object it is", () => {
    const other = {
      __classname__: "datetime.datetime",
      __version__: 2,
      __data__: { timestamp: 0 },
    };

    expect(decodeEnvelopes(other)).toBe(other);
  });

  it("decodes a path nested in an envelope of an unknown class", () => {
    const other = { __classname__: "pkg.Model", __version__: 1, __data__: { file: PATH_ENVELOPE } };

    const decoded = decodeEnvelopes(other) as { __data__: { file: unknown } };

    expect(decoded.__data__.file).toBeInstanceOf(ObjectStoragePath);
  });

  it.each<[string, JsonValue]>([
    ["a string", "s3://b/k"],
    ["a number", 3],
    ["null", null],
    ["an array", [1, "a", [2]]],
    ["an object", { a: { b: [1, 2] }, c: null }],
  ])("returns %s with no envelope in it as it is", (_what, value) => {
    expect(decodeEnvelopes(value)).toBe(value);
  });

  it("does not change what it was given", () => {
    const value = { file: PATH_ENVELOPE };

    decodeEnvelopes(value);

    expect(value.file).toBe(PATH_ENVELOPE);
  });

  it("fails on an envelope of a known class it cannot read", () => {
    expect(() => decodeEnvelopes({ ...PATH_ENVELOPE, __version__: 2 })).toThrowError(
      "newer than this SDK supports",
    );
  });
});
