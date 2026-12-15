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

import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ObjectStoragePath } from "../../src/sdk/object-storage-path.js";
import {
  resetStorage,
  setStoragePackageLoader,
  StorageError,
  StorageNotFoundError,
} from "../../src/sdk/storage.js";
import { runInTaskScope } from "../../src/sdk/task.js";
import { scopeWith } from "./storage-fakes.js";

// The storage package is loaded from its sources, as the SDK loads it from `node_modules`.
beforeEach(() => {
  resetStorage();
  setStoragePackageLoader(() => import("../../storage/src/index.js"));
});

afterEach(() => {
  resetStorage();
  setStoragePackageLoader(undefined);
});

const names = async (dir: ObjectStoragePath) => {
  const found: string[] = [];
  for await (const child of dir.iterdir()) found.push(child.name);
  return found.sort();
};

describe("ObjectStoragePath with the OpenDAL storage package", () => {
  it("shares memory data between the paths of one process", async () => {
    const dir = new ObjectStoragePath("memory:///demo/");
    await dir.mkdir({ existOk: true });
    await dir.join("a.txt").writeText("hello");

    expect(await new ObjectStoragePath("memory:///demo/a.txt").readText()).toBe("hello");
    expect((await dir.join("a.txt").stat()).size).toBe(5);
    expect(await names(dir)).toEqual(["a.txt"]);
  });

  it("copies, moves and deletes", async () => {
    const dir = new ObjectStoragePath("memory:///copy-move/");
    const source = dir.join("a.txt");
    await source.writeText("data");

    await source.copy(dir.join("b.txt"));
    await dir.join("b.txt").move(dir.join("c.txt"));
    expect(await names(dir)).toEqual(["a.txt", "c.txt"]);

    await source.unlink();
    expect(await source.exists()).toBe(false);
    await expect(source.readText()).rejects.toBeInstanceOf(StorageNotFoundError);
    await dir.unlink({ recursive: true });
    expect(await dir.exists()).toBe(false);
  });

  it("streams a copy from memory to a local file", async () => {
    const memory = new ObjectStoragePath("memory:///stream/a.txt");
    await memory.writeText("through a stream");
    const dir = await mkdtemp(join(tmpdir(), "ts-sdk-storage-opendal-"));

    try {
      const local = new ObjectStoragePath(`file://${dir}/copy.txt`);
      await memory.copy(local);
      expect(await local.readText()).toBe("through a stream");
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("refuses a connection for a service that takes none", async () => {
    const path = new ObjectStoragePath("memory:///demo/a.txt", { connId: "aws_default" });
    const failure = path.exists();
    await expect(failure).rejects.toBeInstanceOf(StorageError);
    await expect(failure).rejects.toMatchObject({ code: "InvalidConfig" });
    await expect(failure).rejects.toThrow("takes no connection");
  });

  it("reads the connection of a s3 path through the task's client", async () => {
    const getConnectionOrThrow = vi.fn(async (connId: string) =>
      connId === "wrong_type"
        ? { id: connId, type: "http" }
        : { id: connId, type: "aws", extra: JSON.stringify({ assume_role_method: "saml" }) },
    );
    const scope = scopeWith(new AbortController().signal, { getConnectionOrThrow });
    const inTask = <T>(run: () => Promise<T>) => runInTaskScope(scope, run);

    await expect(
      inTask(() => new ObjectStoragePath("s3://wrong_type@demo/x").exists()),
    ).rejects.toThrow(
      'Connection "wrong_type" has type "http"; the s3 storage backend accepts: aws',
    );

    const saml = inTask(() => new ObjectStoragePath("s3://aws_saml@demo/x").exists());
    await expect(saml).rejects.toMatchObject({ code: "InvalidConfig" });
    await expect(saml).rejects.toThrow(/assume_role_method.*saml/);
    expect(getConnectionOrThrow).toHaveBeenCalledWith("aws_saml");
  });

  it("serves gs, abfs and abfss paths, and checks their connections", async () => {
    const getConnectionOrThrow = vi.fn(async (connId: string) =>
      connId === "gcp_retries"
        ? { id: connId, type: "google_cloud_platform", extra: JSON.stringify({ num_retries: 5 }) }
        : { id: connId, type: "http" },
    );
    const scope = scopeWith(new AbortController().signal, { getConnectionOrThrow });
    const inTask = <T>(run: () => Promise<T>) => runInTaskScope(scope, run);

    const gs = inTask(() => new ObjectStoragePath("gs://gcp_retries@bucket/x").exists());
    await expect(gs).rejects.toMatchObject({ code: "InvalidConfig" });
    await expect(gs).rejects.toThrow(/num_retries/);

    for (const scheme of ["abfs", "abfss"]) {
      await expect(
        inTask(() => new ObjectStoragePath(`${scheme}://wrong_type@files/x`).exists()),
      ).rejects.toThrow('has type "http"; the azdls storage backend accepts: adls, wasb');
    }
  });
});
