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

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { StorageNotFoundError } from "@apache-airflow/ts-sdk";
import type { FileSystem } from "@apache-airflow/ts-sdk";
import { afterEach, describe, expect, it } from "vitest";

import { memory } from "../src/services/memory.js";
import {
  containers,
  flat,
  fsFor,
  localFiles,
  names,
  readBytes,
  text,
  writeBytes,
} from "./helpers.js";

const MIB = 1024 * 1024;

const roots: string[] = [];
afterEach(() => {
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

const services = {
  // Memory cannot copy or rename on its own, so the backend streams.
  memory: async () => fsFor(memory),
  // The local file service copies and renames natively.
  fs: async () => {
    const root = mkdtempSync(join(tmpdir(), "opendal-fs-"));
    roots.push(root);
    return fsFor(localFiles(root));
  },
};

describe.each(Object.entries(services))("the %s service", (_name, makeFs) => {
  let fs: FileSystem;
  const prepare = async () => {
    fs = await makeFs();
    await writeBytes(fs, "/demo/a.txt", text("hello"));
  };

  it("writes and reads an object", async () => {
    await prepare();
    expect(new TextDecoder().decode(await readBytes(fs, "/demo/a.txt"))).toBe("hello");
  });

  it("stats a file, a directory with and without a trailing slash, and the root", async () => {
    await prepare();
    expect(await fs.stat("/demo/a.txt")).toMatchObject({
      path: "/demo/a.txt",
      size: 5,
      isDir: false,
    });
    expect(await fs.stat("/demo")).toMatchObject({ isDir: true, size: null });
    expect(await fs.stat("/demo/")).toMatchObject({ isDir: true });
    expect(await fs.stat("/")).toMatchObject({ isDir: true });
  });

  it("throws StorageNotFoundError for a path that is not there", async () => {
    await prepare();
    await expect(fs.stat("/demo/missing.txt")).rejects.toBeInstanceOf(StorageNotFoundError);
    await expect(fs.stat("/demo/missing.txt")).rejects.toThrow("/demo/missing.txt");
    await expect(fs.openRead("/demo/missing.txt")).rejects.toBeInstanceOf(StorageNotFoundError);
  });

  it("answers exists for a file, a directory and a missing path", async () => {
    await prepare();
    expect(await fs.exists("/demo/a.txt")).toBe(true);
    expect(await fs.exists("/demo")).toBe(true);
    expect(await fs.exists("/demo/missing.txt")).toBe(false);
  });

  it("lists the children of a directory without the directory itself", async () => {
    await prepare();
    await writeBytes(fs, "/demo/sub/b.txt", text("b"));
    const found = await names(fs, "/demo");
    expect(found).toEqual(["/demo/a.txt", "/demo/sub/"]);
    expect(await names(fs, "/demo/sub/")).toEqual(["/demo/sub/b.txt"]);
  });

  it("lists an empty directory made with mkdir, and refuses a missing one or a file", async () => {
    await prepare();
    await fs.mkdir("/empty");
    expect(await names(fs, "/empty")).toEqual([]);
    await expect(names(fs, "/nothing")).rejects.toBeInstanceOf(StorageNotFoundError);
    await expect(names(fs, "/demo/a.txt")).rejects.toThrow("Not a directory");
  });

  it("copies and moves an object", async () => {
    await prepare();
    await fs.copy("/demo/a.txt", "/demo/copy.txt");
    expect(new TextDecoder().decode(await readBytes(fs, "/demo/copy.txt"))).toBe("hello");
    expect(await fs.exists("/demo/a.txt")).toBe(true);

    await fs.move("/demo/copy.txt", "/demo/moved.txt");
    expect(await fs.exists("/demo/copy.txt")).toBe(false);
    expect(new TextDecoder().decode(await readBytes(fs, "/demo/moved.txt"))).toBe("hello");
  });

  it("throws StorageNotFoundError when the source of a copy or a move is missing", async () => {
    await prepare();
    await expect(fs.copy("/demo/none.txt", "/demo/x.txt")).rejects.toBeInstanceOf(
      StorageNotFoundError,
    );
    await expect(fs.move("/demo/none.txt", "/demo/x.txt")).rejects.toBeInstanceOf(
      StorageNotFoundError,
    );
    expect(await fs.exists("/demo/x.txt")).toBe(false);
  });

  it("deletes a file and throws StorageNotFoundError for a missing one", async () => {
    await prepare();
    await fs.delete("/demo/a.txt");
    expect(await fs.exists("/demo/a.txt")).toBe(false);
    await expect(fs.delete("/demo/a.txt")).rejects.toBeInstanceOf(StorageNotFoundError);
  });

  it("deletes a directory only when it is empty or recursive is set", async () => {
    await prepare();
    await expect(fs.delete("/demo")).rejects.toThrow("Directory not empty");
    expect(await fs.exists("/demo/a.txt")).toBe(true);

    await fs.mkdir("/empty");
    await fs.delete("/empty");
    expect(await fs.exists("/empty")).toBe(false);

    await fs.delete("/demo", { recursive: true });
    expect(await fs.exists("/demo")).toBe(false);
  });

  it("mkdir refuses an existing directory unless existOk is set", async () => {
    await prepare();
    await fs.mkdir("/fresh");
    await expect(fs.mkdir("/fresh")).rejects.toMatchObject({ code: "AlreadyExists" });
    await expect(fs.mkdir("/demo")).rejects.toMatchObject({ code: "AlreadyExists" });
    await fs.mkdir("/fresh", { existOk: true });
    await fs.mkdir("/demo", { existOk: true });
  });

  it("streams 12 MiB in chunks of at most 1 MiB", async () => {
    await prepare();
    const chunk = new Uint8Array(MIB).fill(7);
    const writer = (await fs.openWrite("/big.bin")).getWriter();
    for (let index = 0; index < 12; index++) await writer.write(chunk);
    await writer.close();
    expect((await fs.stat("/big.bin")).size).toBe(12 * MIB);

    const sizes: number[] = [];
    const reader = (await fs.openRead("/big.bin")).getReader();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      sizes.push(value.byteLength);
      expect(value.every((byte) => byte === 7)).toBe(true);
    }
    expect(sizes.reduce((sum, size) => sum + size, 0)).toBe(12 * MIB);
    expect(Math.max(...sizes)).toBeLessThanOrEqual(MIB);
  });

  it("reads and writes an empty object", async () => {
    await prepare();
    await writeBytes(fs, "/empty.bin", new Uint8Array());
    expect((await fs.stat("/empty.bin")).size).toBe(0);
    expect(await readBytes(fs, "/empty.bin")).toHaveLength(0);
  });

  it("commits nothing when a write is aborted", async () => {
    await prepare();
    const stream = await fs.openWrite("/aborted.bin");
    const writer = stream.getWriter();
    await writer.write(text("partial"));
    await writer.abort(new Error("stop"));
    expect(await fs.exists("/aborted.bin")).toBe(false);
  });

  it("refuses to read or write a directory path", async () => {
    await prepare();
    await expect(fs.openWrite("/demo/")).rejects.toThrow("Cannot write to a directory path");
    await expect(fs.openRead("/demo/")).rejects.toThrow("Cannot read a directory path");
  });
});

describe("a service with containers", () => {
  it("keeps each container apart and streams a copy between them", async () => {
    const fs = await fsFor(containers);
    await writeBytes(fs, "one/a.txt", text("data"));
    expect(await fs.exists("two/a.txt")).toBe(false);

    await fs.copy("one/a.txt", "two/b.txt");
    expect(new TextDecoder().decode(await readBytes(fs, "two/b.txt"))).toBe("data");
    expect(await fs.exists("one/a.txt")).toBe(true);

    await fs.move("one/a.txt", "two/c.txt");
    expect(await fs.exists("one/a.txt")).toBe(false);
    expect(await names(fs, "two")).toEqual(["two/b.txt", "two/c.txt"]);
  });

  it("lists the root of a container and rejects a path without one", async () => {
    const fs = await fsFor(containers);
    await writeBytes(fs, "one/a.txt", text("data"));
    expect(await names(fs, "one")).toEqual(["one/a.txt"]);
    expect(await names(fs, "one/")).toEqual(["one/a.txt"]);
    await expect(fs.stat("/a.txt")).rejects.toMatchObject({ code: "InvalidConfig" });
  });
});

describe("a service without directories", () => {
  it("does nothing on mkdir, so a directory exists only with an object below it", async () => {
    const fs = await fsFor(flat);
    await fs.mkdir("bucket/new/");
    await fs.mkdir("bucket/new/", { existOk: true });
    expect(await fs.exists("bucket/new/")).toBe(false);
    await expect(names(fs, "bucket/new/")).rejects.toBeInstanceOf(StorageNotFoundError);

    await writeBytes(fs, "bucket/new/a.txt", text("x"));
    expect(await fs.exists("bucket/new/")).toBe(true);
    await expect(fs.mkdir("bucket/new/")).rejects.toMatchObject({ code: "AlreadyExists" });
    await fs.mkdir("bucket/new/", { existOk: true });
  });
});
