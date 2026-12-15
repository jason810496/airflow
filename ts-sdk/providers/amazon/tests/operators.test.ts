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

import { Operator } from "opendal";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { getProviderOperator } from "../../../src/sdk/operator-task.js";
import {
  S3CreateObjectOperator,
  S3ListOperator,
  S3ReadObjectOperator,
} from "../src/operators/s3.js";
import { CONNECTION, inTask } from "./scope.js";
import { opened, resetBuckets, stores } from "./memory-opendal.js";

// The operators open their `s3` buckets through `opendal`; here each bucket is an in-memory store.
vi.mock("opendal", async (importOriginal) =>
  (await import("./memory-opendal.js")).memoryOpendal(await importOriginal()),
);

beforeEach(resetBuckets);

const put = async (name: string, key: string, data: string) => {
  const store = stores.get(name) ?? new Operator("s3", { bucket: name });
  await store.write(key, Buffer.from(data, "utf-8"));
};
const read = async (name: string, key: string) =>
  (await new Operator("s3", { bucket: name }).read(key)).toString("utf-8");

interface Executable<TArgs, TResult> {
  execute(args: TArgs): TResult | Promise<TResult>;
}

/** Runs the operator's class as the runtime does: a new instance in a task that can read `aws_default`. */
function run<TArgs, TResult>(
  operator: unknown,
  args: TArgs,
  connections = { aws_default: CONNECTION },
): Promise<TResult> {
  const instance = getProviderOperator(operator)?.lifecycle?.create();
  return inTask(async () => (instance as Executable<TArgs, TResult>).execute(args), connections);
}

describe("S3ListOperator", () => {
  it("lists the keys under a prefix", async () => {
    await put("reports", "runs/a.json", "{}");
    await put("reports", "runs/b.json", "{}");
    await put("reports", "other.txt", "");

    expect(await run(S3ListOperator, { bucket: "reports", prefix: "runs/" })).toEqual([
      "runs/a.json",
      "runs/b.json",
    ]);
  });

  it("lists every key without a prefix, and applies a delimiter", async () => {
    await put("reports", "runs/a.json", "{}");
    await put("reports", "top.txt", "");

    expect(await run(S3ListOperator, { bucket: "reports" })).toEqual(["runs/a.json", "top.txt"]);
    expect(await run(S3ListOperator, { bucket: "reports", delimiter: "/" })).toEqual(["top.txt"]);
  });

  it("returns an empty list for an empty bucket", async () => {
    expect(await run(S3ListOperator, { bucket: "empty", prefix: "x/" })).toEqual([]);
  });

  it("reads the connection named by awsConnId, and aws_default without one", async () => {
    const moto = { ...CONNECTION, id: "aws_moto", extra: '{"endpoint_url":"http://moto:5000"}' };
    const connections = { aws_default: CONNECTION, aws_moto: moto };

    await run(S3ListOperator, { bucket: "reports", awsConnId: "aws_moto" }, connections);
    await run(S3ListOperator, { bucket: "reports" }, connections);

    expect(opened.map((options) => options["endpoint"])).toEqual([
      "http://moto:5000",
      "http://localhost:5555",
    ]);
  });
});

describe("S3CreateObjectOperator", () => {
  it("writes the data to the key and returns nothing", async () => {
    const result = await run(S3CreateObjectOperator, {
      s3Bucket: "reports",
      s3Key: "runs/a.json",
      data: '{"total":120}',
    });

    expect(result).toBeUndefined();
    expect(await read("reports", "runs/a.json")).toBe('{"total":120}');
  });

  it("takes the bucket from an s3 URL", async () => {
    await run(S3CreateObjectOperator, { s3Key: "s3://reports/from-url.txt", data: "x" });

    expect(await read("reports", "from-url.txt")).toBe("x");
  });

  it("fails on an existing key unless replace is set", async () => {
    await put("reports", "a.txt", "first");
    const args = { s3Bucket: "reports", s3Key: "a.txt", data: "second" };

    await expect(run(S3CreateObjectOperator, args)).rejects.toThrow(
      "The key a.txt already exists.",
    );
    expect(await read("reports", "a.txt")).toBe("first");

    await run(S3CreateObjectOperator, { ...args, replace: true });
    expect(await read("reports", "a.txt")).toBe("second");
  });

  it("refuses a bucket together with an s3 URL", async () => {
    await expect(
      run(S3CreateObjectOperator, { s3Bucket: "reports", s3Key: "s3://reports/a.txt", data: "x" }),
    ).rejects.toThrow(TypeError);
  });
});

describe("S3ReadObjectOperator", () => {
  it("returns the text of the key", async () => {
    await put("reports", "a.txt", "hello");

    expect(await run(S3ReadObjectOperator, { s3Bucket: "reports", s3Key: "a.txt" })).toBe("hello");
  });

  it("takes the bucket from an s3 URL", async () => {
    await put("reports", "dir/a.txt", "from url");

    expect(await run(S3ReadObjectOperator, { s3Key: "s3://reports/dir/a.txt" })).toBe("from url");
  });

  it("fails when the key does not exist, naming it", async () => {
    await expect(
      run(S3ReadObjectOperator, { s3Bucket: "reports", s3Key: "missing.txt" }),
    ).rejects.toThrow("The key missing.txt does not exist in bucket reports");
  });
});
