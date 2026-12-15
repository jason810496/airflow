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

import { ConnectionNotFoundError, type ConnectionResult } from "@apache-airflow/ts-sdk";
import { describe, expect, it, vi } from "vitest";

import { S3Client, S3Hook } from "../src/hooks/s3.js";
import { MemoryBuckets } from "./helpers.js";
import { CONNECTION, inTask } from "./scope.js";

function setup() {
  const buckets = new MemoryBuckets();
  const hook = new S3Hook("aws_default", { openBucket: buckets.open });
  return { buckets, hook };
}

describe("S3Hook", () => {
  it("serves the aws connection type", () => {
    expect(S3Hook.connTypes).toEqual(["aws"]);
  });

  it("builds one client from the connection, which it reads once", async () => {
    const { buckets, hook } = setup();
    const reads: string[] = [];

    await inTask(
      async () => {
        const [first, second] = await Promise.all([hook.getConn(), hook.getConn()]);
        expect(first).toBeInstanceOf(S3Client);
        expect(second).toBe(first);
        expect(await hook.getConn()).toBe(first);
      },
      { aws_default: CONNECTION },
      reads,
    );

    expect(reads).toEqual(["aws_default"]);
    expect(buckets.opened).toEqual([]);
  });

  it("opens one operator for each bucket, with the options of the connection", async () => {
    const { buckets, hook } = setup();

    await inTask(async () => {
      const client = await hook.getConn();
      expect(client.bucket("reports")).toBe(client.bucket("reports"));
      expect(client.bucket("reports")).not.toBe(client.bucket("archive"));
    });

    expect(buckets.opened).toEqual([
      {
        access_key_id: "AKIA",
        secret_access_key: "secret",
        endpoint: "http://localhost:5555",
        region: "eu-west-1",
        bucket: "reports",
      },
      {
        access_key_id: "AKIA",
        secret_access_key: "secret",
        endpoint: "http://localhost:5555",
        region: "eu-west-1",
        bucket: "archive",
      },
    ]);
  });

  it("reads the connection the hook names", async () => {
    const buckets = new MemoryBuckets();
    const reads: string[] = [];

    await inTask(
      async () => {
        await new S3Hook("aws_moto", { openBucket: buckets.open }).getConn();
        await new S3Hook(undefined, { openBucket: buckets.open }).getConn();
      },
      { aws_moto: { ...CONNECTION, id: "aws_moto" }, aws_default: CONNECTION },
      reads,
    );

    expect(reads).toEqual(["aws_moto", "aws_default"]);
  });

  it("does not keep a failed build, so the next call asks again", async () => {
    const { hook } = setup();
    const connections: Record<string, ConnectionResult> = {};

    await inTask(async () => {
      await expect(hook.getConn()).rejects.toThrow(ConnectionNotFoundError);
      connections["aws_default"] = CONNECTION;
      expect(await hook.getConn()).toBeInstanceOf(S3Client);
    }, connections);
  });

  it("fails on a connection it cannot apply, naming the field", async () => {
    const { hook } = setup();
    const connections = {
      aws_default: { ...CONNECTION, extra: JSON.stringify({ role_arn: "arn:aws:iam::1:role/r" }) },
    };

    await inTask(async () => {
      await expect(hook.getConn()).rejects.toThrow('does not support "role_arn"');
    }, connections);
  });
});

describe("S3Hook.parseS3Url", () => {
  it.each([
    ["s3://bucket/key.txt", ["bucket", "key.txt"]],
    ["s3://bucket/dir/sub/key.txt", ["bucket", "dir/sub/key.txt"]],
    ["S3://bucket/key", ["bucket", "key"]],
    ["s3a://bucket/key", ["bucket", "key"]],
    ["s3n://bucket/key", ["bucket", "key"]],
    ["s3://bucket", ["bucket", ""]],
    ["s3://bucket/", ["bucket", ""]],
  ])("splits %s", (url, expected) => {
    expect(S3Hook.parseS3Url(url)).toEqual(expected);
  });

  it.each(["key.txt", "s3:///key", "https://bucket.s3.eu-west-1.amazonaws.com/key", "gs://b/k"])(
    "refuses %s",
    (url) => {
      expect(() => S3Hook.parseS3Url(url)).toThrow("Please provide a bucket name");
    },
  );
});

describe("S3Hook.getS3BucketKey", () => {
  it("returns a bucket and a relative key as they are", () => {
    expect(S3Hook.getS3BucketKey("reports", "a/b.json", "s3Bucket", "s3Key")).toEqual([
      "reports",
      "a/b.json",
    ]);
  });

  it("reads the bucket from a URL when no bucket is given", () => {
    expect(S3Hook.getS3BucketKey(undefined, "s3://reports/a.json", "s3Bucket", "s3Key")).toEqual([
      "reports",
      "a.json",
    ]);
    expect(S3Hook.getS3BucketKey(null, "s3://reports/a.json", "s3Bucket", "s3Key")).toEqual([
      "reports",
      "a.json",
    ]);
  });

  it("refuses a URL next to a bucket, naming both arguments", () => {
    expect(() =>
      S3Hook.getS3BucketKey("reports", "s3://reports/a.json", "s3Bucket", "s3Key"),
    ).toThrow(
      new TypeError(
        "If `s3Bucket` is provided, s3Key should be a relative path from root level, rather than a full s3:// url",
      ),
    );
  });

  it("refuses a key with no bucket and no URL", () => {
    expect(() => S3Hook.getS3BucketKey(undefined, "a.json", "s3Bucket", "s3Key")).toThrow(
      "Please provide a bucket name",
    );
  });
});

describe("S3Hook.listKeys", () => {
  async function seeded() {
    const { buckets, hook } = setup();
    for (const key of [
      "runs/a.json",
      "runs/b.json",
      "runs/2026/c.json",
      "runs-old/d.json",
      "runsx",
      "top.txt",
    ]) {
      await buckets.put("reports", key, key);
    }
    return hook;
  }

  const list = async (prefix?: string, delimiter?: string) => {
    const hook = await seeded();
    return inTask(async () => (await hook.listKeys("reports", prefix, delimiter)).sort());
  };

  it("lists every key of the bucket by default", async () => {
    expect(await list()).toEqual([
      "runs-old/d.json",
      "runs/2026/c.json",
      "runs/a.json",
      "runs/b.json",
      "runsx",
      "top.txt",
    ]);
  });

  it("lists the keys under a directory prefix, at any depth", async () => {
    expect(await list("runs/")).toEqual(["runs/2026/c.json", "runs/a.json", "runs/b.json"]);
  });

  it("matches a prefix that is not a directory as a string prefix", async () => {
    expect(await list("runs")).toEqual([
      "runs-old/d.json",
      "runs/2026/c.json",
      "runs/a.json",
      "runs/b.json",
      "runsx",
    ]);
    expect(await list("runs/a")).toEqual(["runs/a.json"]);
    expect(await list("ru")).toHaveLength(5);
  });

  it("leaves out the keys below a delimiter, as S3 rolls them into a common prefix", async () => {
    expect(await list("runs/", "/")).toEqual(["runs/a.json", "runs/b.json"]);
    expect(await list("", "/")).toEqual(["runsx", "top.txt"]);
    expect(await list("runs", "/")).toEqual(["runsx"]);
  });

  it("applies a delimiter that is not a slash to the rest after the prefix", async () => {
    expect(await list("runs/", "2026")).toEqual(["runs/a.json", "runs/b.json"]);
    expect(await list("runs", "-")).toEqual([
      "runs/2026/c.json",
      "runs/a.json",
      "runs/b.json",
      "runsx",
    ]);
  });

  it("leaves out directory entries, which are not keys", async () => {
    const { buckets, hook } = setup();
    await buckets.put("reports", "a.txt", "");
    await buckets.bucket("reports").createDir("empty/");

    await inTask(async () => {
      expect(await hook.listKeys("reports")).toEqual(["a.txt"]);
      expect(await hook.listKeys("reports", "", "/")).toEqual(["a.txt"]);
    });
  });

  it("returns nothing for a prefix no key has, or a directory that does not exist", async () => {
    expect(await list("nothing")).toEqual([]);
    expect(await list("nothing/deeper/")).toEqual([]);
  });
});

describe("S3Hook key checks", () => {
  it("checks whether a key exists", async () => {
    const { buckets, hook } = setup();
    await buckets.put("reports", "runs/a.json", "{}");

    await inTask(async () => {
      expect(await hook.checkForKey("runs/a.json", "reports")).toBe(true);
      expect(await hook.checkForKey("runs/b.json", "reports")).toBe(false);
      expect(await hook.checkForKey("runs", "reports")).toBe(false);
      expect(await hook.checkForKey("runs/a.json", "other")).toBe(false);
    });
  });

  it("checks for a key that matches a pattern", async () => {
    const { buckets, hook } = setup();
    await buckets.put("reports", "runs/2026/a.json", "{}");
    await buckets.put("reports", "runs/2026/b.csv", "");

    await inTask(async () => {
      expect(await hook.checkForWildcardKey("runs/*/a.json", "reports")).toBe(true);
      expect(await hook.checkForWildcardKey("runs/2026/?.csv", "reports")).toBe(true);
      expect(await hook.checkForWildcardKey("runs/2026/[ab].json", "reports")).toBe(true);
      expect(await hook.checkForWildcardKey("runs/2027/*", "reports")).toBe(false);
      expect(await hook.checkForWildcardKey("runs/*.parquet", "reports")).toBe(false);
      expect(await hook.checkForWildcardKey("*", "empty")).toBe(false);
    });
  });
});

describe("a failed OpenDAL call", () => {
  const NO_SUCH_BUCKET = new Error(
    "ConfigInvalid (permanent) at list, context: { service_operation: ListObjectsV2, " +
      'uri: http://127.0.0.1:5555/reports?list-type=2&prefix=runs/, response: Parts { status: 404, headers: {"x-amzn-requestid": "r"} } } ' +
      '=> S3Error { code: "NoSuchBucket", message: "The specified bucket does not exist", resource: "", request_id: "r" }',
  );

  it("names the action and the reason, and keeps the request out of the message", async () => {
    const { buckets, hook } = setup();
    vi.spyOn(buckets.bucket("reports"), "list").mockRejectedValue(NO_SUCH_BUCKET);

    await inTask(async () => {
      const failure = hook.listKeys("reports", "runs/");
      await expect(failure).rejects.toThrow(
        "Could not list s3://reports/runs/: NoSuchBucket: The specified bucket does not exist",
      );
      await expect(failure).rejects.not.toThrow(/127\.0\.0\.1|x-amzn/);
      await expect(failure).rejects.toHaveProperty("cause", NO_SUCH_BUCKET);
    });
  });

  it("describes a failure of each call, and passes an error that is not OpenDAL's through", async () => {
    const { buckets, hook } = setup();
    const operator = buckets.bucket("reports");
    const denied = new Error(
      'PermissionDenied (persistent) at write, context: { path: a.txt } => S3Error { code: "AccessDenied", message: "Access Denied", resource: "", request_id: "r" }',
    );
    vi.spyOn(operator, "exists").mockResolvedValue(false);
    vi.spyOn(operator, "write").mockRejectedValue(denied);
    vi.spyOn(operator, "read")
      .mockRejectedValueOnce(denied)
      .mockRejectedValueOnce(new TypeError("boom"));

    await inTask(async () => {
      await expect(hook.loadString("x", "a.txt", "reports")).rejects.toThrow(
        "Could not write s3://reports/a.txt: AccessDenied: Access Denied",
      );
      await expect(hook.readKey("a.txt", "reports")).rejects.toThrow(
        "Could not read s3://reports/a.txt: AccessDenied: Access Denied",
      );
      await expect(hook.readKey("a.txt", "reports")).rejects.toThrow(new TypeError("boom"));
    });
  });

  it("falls back to the text after the arrow when the body is not an S3 error", async () => {
    const { buckets, hook } = setup();
    const refused = new Error(
      "Unexpected (temporary) at stat, context: { uri: http://x } => send http request",
    );
    vi.spyOn(buckets.bucket("reports"), "exists").mockRejectedValue(refused);

    await inTask(async () => {
      await expect(hook.checkForKey("a.txt", "reports")).rejects.toThrow(
        "Could not check s3://reports/a.txt: send http request",
      );
    });
  });
});

describe("S3Hook.checkForWildcardKey", () => {
  it("lists only the directory before the first wildcard", async () => {
    const { buckets, hook } = setup();
    await buckets.put("reports", "runs/2026/a.json", "{}");
    const list = vi.spyOn(buckets.bucket("reports"), "list");

    await inTask(async () => {
      expect(await hook.checkForWildcardKey("runs/2026/*.json", "reports")).toBe(true);
      expect(await hook.checkForWildcardKey("runs/20??/a.json", "reports")).toBe(true);
    });

    expect(list.mock.calls.map(([directory]) => directory)).toEqual(["runs/2026/", "runs/"]);
  });
});

describe("S3Hook.readKey", () => {
  it("returns the text of a key", async () => {
    const { buckets, hook } = setup();
    await buckets.put("reports", "a.txt", "héllo wörld");

    await inTask(async () => {
      expect(await hook.readKey("a.txt", "reports")).toBe("héllo wörld");
    });
  });

  it("names the key and the bucket when the key does not exist", async () => {
    const { hook } = setup();

    await inTask(async () => {
      const failure = hook.readKey("missing.txt", "reports");
      await expect(failure).rejects.toThrow("The key missing.txt does not exist in bucket reports");
      await expect(failure).rejects.toHaveProperty("cause");
    });
  });
});

describe("S3Hook.loadString", () => {
  it("writes the text as UTF-8", async () => {
    const { buckets, hook } = setup();

    await inTask(async () => {
      await hook.loadString("héllo", "dir/a.txt", "reports");
    });

    expect((await buckets.bucket("reports").read("dir/a.txt")).toString("utf-8")).toBe("héllo");
  });

  it("fails on an existing key and leaves it unchanged, as Python does", async () => {
    const { buckets, hook } = setup();
    await buckets.put("reports", "a.txt", "first");

    await inTask(async () => {
      await expect(hook.loadString("second", "a.txt", "reports")).rejects.toThrow(
        "The key a.txt already exists.",
      );
      await expect(hook.loadString("second", "a.txt", "reports", false)).rejects.toThrow(
        "already exists",
      );
    });

    expect((await buckets.bucket("reports").read("a.txt")).toString()).toBe("first");
  });

  it("overwrites an existing key with replace", async () => {
    const { buckets, hook } = setup();
    await buckets.put("reports", "a.txt", "first");

    await inTask(async () => {
      await hook.loadString("second", "a.txt", "reports", true);
    });

    expect((await buckets.bucket("reports").read("a.txt")).toString()).toBe("second");
  });
});
