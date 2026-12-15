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

import { ObjectStoragePath } from "../../src/sdk/object-storage-path.js";
import { toPlainJson } from "../../src/sdk/plain-json.js";

// Expected strings are what Python's `ObjectStoragePath` gives, except where a case says it differs.
const PYTHON_ENVELOPE = {
  __classname__: "airflow.sdk.io.path.ObjectStoragePath",
  __version__: 1,
  __data__: { path: "s3://aws_default@bucket/key/a.json", conn_id: "aws_default", kwargs: {} },
};

describe("ObjectStoragePath parsing", () => {
  it.each([
    // [url, protocol, connId, container, key, string]
    ["s3://aws_default@bucket/key/a.json", "s3", "aws_default", "bucket", "key/a.json", undefined],
    ["s3://bucket/", "s3", null, "bucket", "", undefined],
    ["s3://c@bucket", "s3", "c", "bucket", "", "s3://c@bucket/"],
    ["s3a://c@b/k", "s3a", "c", "b", "k", undefined],
    ["S3://B/K", "s3", null, "B", "K", "s3://B/K"],
    ["s3://@b/k", "s3", null, "b", "k", "s3://b/k"],
    ["s3://b/k/", "s3", null, "b", "k/", undefined],
    ["s3://b/a//b", "s3", null, "b", "a//b", undefined],
    ["gs://b/a b/c?x=1", "gs", null, "b", "a b/c?x=1", undefined],
    ["file:///tmp/x", "file", null, "", "tmp/x", undefined],
    // Python keeps `/tmp/x` with no scheme.
    ["/tmp/x", "file", null, "", "tmp/x", "file:///tmp/x"],
    // Python reads `a` as the container of a memory path.
    ["memory:///a/b", "memory", null, "", "a/b", undefined],
    ["memory://a/b", "memory", null, "", "a/b", "memory:///a/b"],
  ])("reads %s", (url, protocol, connId, container, key, string) => {
    const path = new ObjectStoragePath(url);

    expect(path).toMatchObject({ protocol, connId, container, key });
    expect(path.toString()).toBe(string ?? url);
    expect(path.storageOptions).toEqual({});
  });

  it("lets the connId option override the one in the URL", () => {
    expect(new ObjectStoragePath("s3://c@b/k", { connId: "other" })).toMatchObject({
      connId: "other",
      container: "b",
    });
    expect(new ObjectStoragePath("s3://b/k", { connId: "other" }).toString()).toBe(
      "s3://other@b/k",
    );
  });

  it.each([["bucket/key"], ["s3:/b/k"], ["1s3://b/k"], [""]])("rejects %j", (url) => {
    expect(() => new ObjectStoragePath(url)).toThrowError(TypeError);
    expect(() => new ObjectStoragePath(url)).toThrowError(/is not an object storage URL/);
  });

  it("rejects what is not a string", () => {
    expect(() => new ObjectStoragePath(42 as never)).toThrowError(
      "An ObjectStoragePath takes a string URL, not a number",
    );
  });

  it("rejects a connection ID that would corrupt the URL", () => {
    expect(() => new ObjectStoragePath("s3://b/k", { connId: "a/b" })).toThrowError(RangeError);
  });
});

describe("ObjectStoragePath storage options", () => {
  it("keeps a frozen copy the caller cannot change", () => {
    const options = { anon: true, nested: { retries: 2 } };
    const path = new ObjectStoragePath("s3://b/k", { storageOptions: options });
    options.nested.retries = 9;

    expect(path.storageOptions).toEqual({ anon: true, nested: { retries: 2 } });
    expect(Object.isFrozen(path.storageOptions)).toBe(true);
    expect(Object.isFrozen(path.storageOptions["nested"])).toBe(true);
  });

  it.each([
    ["a Date", { when: new Date(0) }],
    ["a function", { fn: () => 1 }],
  ])("rejects %s, which is not JSON", (_what, storageOptions) => {
    expect(() => new ObjectStoragePath("s3://b/k", { storageOptions })).toThrowError(
      /storageOptions of an ObjectStoragePath holds/,
    );
  });

  it("rejects options that are not an object", () => {
    expect(() => new ObjectStoragePath("s3://b/k", { storageOptions: [] as never })).toThrowError(
      "storageOptions of an ObjectStoragePath must be a plain object, not an array",
    );
  });
});

describe("ObjectStoragePath name and parent", () => {
  it.each([
    ["s3://aws_default@bucket/key/a.json", "a.json", "s3://aws_default@bucket/key"],
    ["s3://c@b/k", "k", "s3://c@b/"],
    ["s3a://c@b/k", "k", "s3a://c@b/"],
    ["s3://b/k/", "k", "s3://b/"],
    ["s3://b/a//b", "b", "s3://b/a"],
    ["s3://b/", "", "s3://b/"],
    ["file:///tmp/x", "x", "file:///tmp"],
    ["file:///tmp", "tmp", "file:///"],
    ["file:///", "", "file:///"],
  ])("%s is named %j with parent %s", (url, name, parent) => {
    const path = new ObjectStoragePath(url);

    expect(path.name).toBe(name);
    expect(path.parent.toString()).toBe(parent);
  });

  it("keeps the connection and storage options on the parent", () => {
    const path = new ObjectStoragePath("s3://c@b/a/k", { storageOptions: { anon: true } });

    expect(path.parent.connId).toBe("c");
    expect(path.parent.storageOptions).toEqual({ anon: true });
  });
});

describe("ObjectStoragePath.join", () => {
  it.each([
    ["s3://c@b/a", ["x", "y"], "s3://c@b/a/x/y"],
    ["s3://c@b/a", ["x/y"], "s3://c@b/a/x/y"],
    ["s3://c@b/a/", ["x"], "s3://c@b/a/x"],
    ["s3://c@b/a", ["x/"], "s3://c@b/a/x/"],
    ["s3://c@b/a", ["x/", "y"], "s3://c@b/a/x/y"],
    ["s3://c@b/", ["x"], "s3://c@b/x"],
    ["file:///tmp", ["x"], "file:///tmp/x"],
    ["file:///", ["x"], "file:///x"],
    ["s3://c@b/a", [], "s3://c@b/a"],
    ["s3://c@b/a", [""], "s3://c@b/a"],
  ])("joins %s and %j", (url, parts, expected) => {
    expect(new ObjectStoragePath(url).join(...parts).toString()).toBe(expected);
  });

  it("keeps the connection and storage options", () => {
    const joined = new ObjectStoragePath("s3://c@b/a", { storageOptions: { anon: true } }).join(
      "x",
    );

    expect(joined.connId).toBe("c");
    expect(joined.storageOptions).toEqual({ anon: true });
  });

  it.each([["/x"], ["../x"], ["a/../b"]])("rejects %j", (part) => {
    expect(() => new ObjectStoragePath("s3://b/a").join(part)).toThrowError(RangeError);
  });

  it("round-trips with parent", () => {
    const path = new ObjectStoragePath("s3://c@b/a");

    expect(path.join("x").parent.toString()).toBe(path.toString());
  });
});

describe("ObjectStoragePath envelope", () => {
  it("writes the envelope Python's serde writes", () => {
    const path = new ObjectStoragePath("s3://aws_default@bucket/key/a.json");

    expect(path.toJSON()).toEqual(PYTHON_ENVELOPE);
    expect(JSON.parse(JSON.stringify(path))).toEqual(PYTHON_ENVELOPE);
  });

  it("writes the storage options as kwargs, as a copy", () => {
    const path = new ObjectStoragePath("s3://b/k", { storageOptions: { anon: true } });
    const envelope = path.toJSON();

    expect(envelope.__data__).toEqual({ path: "s3://b/k", conn_id: null, kwargs: { anon: true } });
    envelope.__data__.kwargs["anon"] = false;
    expect(path.storageOptions).toEqual({ anon: true });
  });

  it("reads an envelope Python wrote, with the connection and options", () => {
    const path = ObjectStoragePath.fromJSON({
      ...PYTHON_ENVELOPE,
      __data__: { ...PYTHON_ENVELOPE.__data__, kwargs: { anon: true } },
    } as never);

    expect(path.toString()).toBe("s3://aws_default@bucket/key/a.json");
    expect(path.connId).toBe("aws_default");
    expect(path.storageOptions).toEqual({ anon: true });
  });

  it.each([
    ["no kwargs", { path: "s3://b/k", conn_id: null }],
    ["null kwargs", { path: "s3://b/k", conn_id: null, kwargs: null }],
    ["no conn_id", { path: "s3://b/k", kwargs: {} }],
  ])("reads an envelope with %s", (_what, data) => {
    const path = ObjectStoragePath.fromJSON({ ...PYTHON_ENVELOPE, __data__: data } as never);

    expect(path.toString()).toBe("s3://b/k");
    expect(path.storageOptions).toEqual({});
  });

  it("round-trips through JSON", () => {
    const path = new ObjectStoragePath("s3://c@b/a/k", { storageOptions: { anon: true } });
    const copy = ObjectStoragePath.fromJSON(JSON.parse(JSON.stringify(path)));

    expect(copy).toEqual(path);
  });

  it("refuses an envelope of a newer version", () => {
    expect(() =>
      ObjectStoragePath.fromJSON({ ...PYTHON_ENVELOPE, __version__: 2 } as never),
    ).toThrowError("ObjectStoragePath envelope version 2 is newer than this SDK supports (1)");
  });

  it.each([
    ["another class", { ...PYTHON_ENVELOPE, __classname__: "datetime.datetime" }],
    ["no version", { ...PYTHON_ENVELOPE, __version__: undefined }],
    ["a version of 0", { ...PYTHON_ENVELOPE, __version__: 0 }],
    ["no data", { ...PYTHON_ENVELOPE, __data__: null }],
    ["a path that is not a string", { ...PYTHON_ENVELOPE, __data__: { path: 1 } }],
    [
      "a conn_id that is not a string",
      { ...PYTHON_ENVELOPE, __data__: { path: "s3://b/k", conn_id: 1 } },
    ],
    [
      "kwargs that are not an object",
      { ...PYTHON_ENVELOPE, __data__: { path: "s3://b/k", kwargs: [] } },
    ],
    ["not an object", "s3://b/k"],
  ])("refuses an envelope with %s", (_what, envelope) => {
    expect(() => ObjectStoragePath.fromJSON(envelope as never)).toThrowError(TypeError);
  });
});

describe("a path as plain JSON", () => {
  it("is encoded as its envelope wherever it sits", () => {
    const path = new ObjectStoragePath("s3://aws_default@bucket/key/a.json");

    expect(toPlainJson({ a: [path], b: path }, "value")).toEqual({
      a: [PYTHON_ENVELOPE],
      b: PYTHON_ENVELOPE,
    });
  });

  it("leaves a Date rejected, since only a path chooses its own encoding", () => {
    expect(() => toPlainJson({ when: new Date(0) }, "value")).toThrowError(
      "value holds a Date at when, which JSON cannot carry",
    );
  });
});
