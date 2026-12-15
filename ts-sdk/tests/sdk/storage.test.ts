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

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ObjectStoragePath } from "../../src/sdk/object-storage-path.js";
import {
  NoStorageBackendError,
  registerStorageBackend,
  resetStorage,
  setStoragePackageLoader,
  StorageError,
  StorageNotFoundError,
} from "../../src/sdk/storage.js";
import { runInTaskScope } from "../../src/sdk/task.js";
import { fakeStore, scopeWith } from "./storage-fakes.js";

const PACKAGE = "@apache-airflow/ts-sdk-storage";

function notInstalled(): Error {
  return Object.assign(new Error(`Cannot find package '${PACKAGE}' imported from /x/bundle.mjs`), {
    code: "ERR_MODULE_NOT_FOUND",
  });
}

beforeEach(() => {
  resetStorage();
  setStoragePackageLoader(() => Promise.reject(notInstalled()));
});

afterEach(() => {
  resetStorage();
  setStoragePackageLoader(undefined);
});

describe("storage backend resolution", () => {
  it("serves a path from a registered backend and gives it the file system path", async () => {
    const store = fakeStore("s3");
    registerStorageBackend(store.backend);

    await new ObjectStoragePath("s3://c@bucket/dir/a.txt").writeText("hi");

    expect([...store.files.keys()]).toEqual(["bucket/dir/a.txt"]);
    expect(store.getFsCalls).toEqual([["c", {}]]);
  });

  it("gives a path with no container an absolute file system path", async () => {
    const store = fakeStore("memory");
    registerStorageBackend(store.backend);

    await new ObjectStoragePath("memory:///a/b.txt").writeText("hi");

    expect([...store.files.keys()]).toEqual(["/a/b.txt"]);
  });

  it("serves every alias of a scheme and shares one file system among them", async () => {
    const store = fakeStore("s3", "s3a");
    registerStorageBackend(store.backend);

    await new ObjectStoragePath("s3://c@b/x").writeText("1");
    await new ObjectStoragePath("s3a://c@b/y").writeText("2");

    expect(store.getFsCalls).toHaveLength(1);
    expect([...store.files.keys()].sort()).toEqual(["b/x", "b/y"]);
  });

  it("caches a file system per connection and options, whatever their key order", async () => {
    const store = fakeStore("s3");
    registerStorageBackend(store.backend);
    const open = (url: string, storageOptions: Record<string, unknown> = {}) =>
      new ObjectStoragePath(url, { storageOptions }).exists();

    await open("s3://c@b/1", { a: 1, b: { x: 1, y: 2 } });
    await open("s3://c@other/2", { b: { y: 2, x: 1 }, a: 1 });
    expect(store.getFsCalls).toHaveLength(1);

    await open("s3://d@b/3", { a: 1, b: { x: 1, y: 2 } });
    await open("s3://c@b/4", { a: 2 });
    expect(store.getFsCalls.map(([connId]) => connId)).toEqual(["c", "d", "c"]);
  });

  it("does not cache a file system that failed to open", async () => {
    const store = fakeStore("s3");
    let calls = 0;
    registerStorageBackend({
      schemes: ["s3"],
      async getFs(connId, options, env) {
        if (++calls === 1) throw new StorageError("no connection", "InvalidConfig");
        return store.backend.getFs(connId, options, env);
      },
    });
    const path = new ObjectStoragePath("s3://c@b/x");

    await expect(path.exists()).rejects.toMatchObject({ code: "InvalidConfig" });
    await expect(path.exists()).resolves.toBe(false);
  });

  it("lets a later registration replace an earlier one", async () => {
    const first = fakeStore("s3");
    const second = fakeStore("s3");
    registerStorageBackend(first.backend);
    registerStorageBackend(second.backend);

    await new ObjectStoragePath("s3://b/x").writeText("hi");

    expect(first.files.size).toBe(0);
    expect(second.files.size).toBe(1);
  });

  it("serves a file path with no registration and lets a registration replace it", async () => {
    await expect(new ObjectStoragePath("file:///no/such/file").exists()).resolves.toBe(false);

    const store = fakeStore("file");
    registerStorageBackend(store.backend);
    await new ObjectStoragePath("file:///no/such/file").writeText("hi");
    expect([...store.files.keys()]).toEqual(["/no/such/file"]);
  });

  it("hands the backend an env that reads a connection through the task's client", async () => {
    const store = fakeStore("s3");
    registerStorageBackend(store.backend);
    await new ObjectStoragePath("s3://c@b/x").exists();
    const [env] = store.env;
    const connection = { id: "c", type: "aws" };
    const getConnectionOrThrow = vi.fn().mockResolvedValue(connection);

    const read = await runInTaskScope(
      scopeWith(new AbortController().signal, { getConnectionOrThrow }),
      () => env?.getConnection("c"),
    );

    expect(read).toBe(connection);
    expect(getConnectionOrThrow).toHaveBeenCalledWith("c");
    expect(env?.errors).toEqual({ NotFound: StorageNotFoundError, Storage: StorageError });
  });
});

describe("a scheme with no backend", () => {
  it("throws NoStorageBackendError naming the scheme and the package on the first I/O call", async () => {
    const path = new ObjectStoragePath("s3://aws_default@demo/x");

    const failure = await path.exists().catch((error: unknown) => error);

    expect(failure).toBeInstanceOf(NoStorageBackendError);
    expect(failure).toMatchObject({ name: "NoStorageBackendError", scheme: "s3" });
    expect((failure as Error).message).toContain(`Install ${PACKAGE}`);
    expect((failure as Error).message).toContain("registerStorageBackend");
  });

  it("never throws it while a path is built, joined or printed", () => {
    const path = new ObjectStoragePath("s3://aws_default@demo/x");

    expect(path.join("y").parent.name).toBe("x");
    expect(path.toString()).toBe("s3://aws_default@demo/x");
    expect(path.toJSON().__data__.path).toBe("s3://aws_default@demo/x");
  });
});

describe("the storage package", () => {
  it("is imported once and its backends serve the schemes nothing else serves", async () => {
    const s3 = fakeStore("s3", "s3a");
    const gcs = fakeStore("gcs");
    const loader = vi.fn().mockResolvedValue({ backends: [s3.backend, gcs.backend] });
    setStoragePackageLoader(loader);

    await new ObjectStoragePath("s3://b/x").writeText("1");
    await new ObjectStoragePath("gcs://b/y").writeText("2");
    await new ObjectStoragePath("s3a://b/z").writeText("3");

    expect(loader).toHaveBeenCalledTimes(1);
    expect([...s3.files.keys()].sort()).toEqual(["b/x", "b/z"]);
    expect([...gcs.files.keys()]).toEqual(["b/y"]);
  });

  it("does not replace a backend registered for one of its schemes", async () => {
    const mine = fakeStore("gcs");
    const packaged = fakeStore("s3", "gcs");
    registerStorageBackend(mine.backend);
    setStoragePackageLoader(() => Promise.resolve({ backends: [packaged.backend] }));

    await new ObjectStoragePath("s3://b/x").writeText("1");
    await new ObjectStoragePath("gcs://b/y").writeText("2");

    expect(packaged.files.size).toBe(1);
    expect([...mine.files.keys()]).toEqual(["b/y"]);
  });

  it("lets a registration made after the package loaded replace the package's backend", async () => {
    const packaged = fakeStore("s3");
    const mine = fakeStore("s3");
    setStoragePackageLoader(() => Promise.resolve({ backends: [packaged.backend] }));
    await new ObjectStoragePath("s3://b/x").writeText("1");

    registerStorageBackend(mine.backend);
    await new ObjectStoragePath("s3://b/y").writeText("2");

    expect([...packaged.files.keys()]).toEqual(["b/x"]);
    expect([...mine.files.keys()]).toEqual(["b/y"]);
  });

  it("remembers that it is not installed", async () => {
    const loader = vi.fn().mockRejectedValue(notInstalled());
    setStoragePackageLoader(loader);

    await expect(new ObjectStoragePath("s3://b/x").exists()).rejects.toBeInstanceOf(
      NoStorageBackendError,
    );
    await expect(new ObjectStoragePath("gcs://b/x").exists()).rejects.toBeInstanceOf(
      NoStorageBackendError,
    );

    expect(loader).toHaveBeenCalledTimes(1);
  });

  it("lists the schemes with a backend when it is installed but does not serve a scheme", async () => {
    setStoragePackageLoader(() =>
      Promise.resolve({ backends: [fakeStore("s3", "s3a").backend, fakeStore("gs").backend] }),
    );
    registerStorageBackend(fakeStore("custom").backend);

    const failure = await new ObjectStoragePath("sftp://host/x").exists().catch((e: unknown) => e);

    expect(failure).toBeInstanceOf(NoStorageBackendError);
    expect((failure as Error).message).toContain(
      "Schemes with a backend: file, custom, s3, s3a, gs",
    );
    expect((failure as Error).message).not.toContain("Install");
  });

  it("rethrows an import error of anything else and imports again on the next call", async () => {
    const broken = Object.assign(new Error("Cannot find package 'opendal' imported from /x"), {
      code: "ERR_MODULE_NOT_FOUND",
    });
    const store = fakeStore("s3");
    const loader = vi
      .fn()
      .mockRejectedValueOnce(broken)
      .mockResolvedValue({ backends: [store.backend] });
    setStoragePackageLoader(loader);

    await expect(new ObjectStoragePath("s3://b/x").exists()).rejects.toBe(broken);
    await expect(new ObjectStoragePath("s3://b/x").exists()).resolves.toBe(false);
    expect(loader).toHaveBeenCalledTimes(2);
  });

  it("fails when the package exports no backends", async () => {
    setStoragePackageLoader(() => Promise.resolve({}));

    await expect(new ObjectStoragePath("s3://b/x").exists()).rejects.toMatchObject({
      name: "StorageError",
      code: "InvalidConfig",
    });
  });
});
