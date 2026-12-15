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

import { mkdir, mkdtemp, readdir, readFile, rm, stat, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { StorageError, StorageNotFoundError, type FileSystem } from "../../src/sdk/storage.js";
import { fileBackend } from "../../src/sdk/storage-file.js";
import { readAll, writeAll } from "../../src/sdk/storage-stream.js";

let dir: string;
let fs: FileSystem;

beforeEach(async () => {
  dir = await mkdtemp(join(tmpdir(), "ts-sdk-storage-file-"));
  fs = await fileBackend.getFs(
    null,
    {},
    {
      getConnection: () => Promise.reject(new Error("the file backend reads no connection")),
      errors: { NotFound: StorageNotFoundError, Storage: StorageError },
    },
  );
});

afterEach(async () => {
  await rm(dir, { recursive: true, force: true });
});

describe("the file backend", () => {
  it("writes and reads bytes through streams", async () => {
    const path = join(dir, "a.bin");

    await writeAll(await fs.openWrite(path), new Uint8Array([104, 105, 0, 255]));

    expect([...(await readAll(await fs.openRead(path)))]).toEqual([104, 105, 0, 255]);
    expect(await readdir(dir)).toEqual(["a.bin"]);
  });

  it("writes an empty file", async () => {
    const path = join(dir, "empty");

    await writeAll(await fs.openWrite(path), new Uint8Array());

    expect(await fs.stat(path)).toMatchObject({ size: 0, isDir: false });
  });

  it("replaces a file only when the write is closed", async () => {
    const path = join(dir, "a.txt");
    await writeFile(path, "old");

    const writer = (await fs.openWrite(path)).getWriter();
    await writer.write(new TextEncoder().encode("new"));
    expect(await readFile(path, "utf8")).toBe("old");
    await writer.close();

    expect(await readFile(path, "utf8")).toBe("new");
    expect(await readdir(dir)).toEqual(["a.txt"]);
  });

  it("keeps the old content and leaves no file behind when a write is aborted", async () => {
    const path = join(dir, "a.txt");
    await writeFile(path, "old");

    const writer = (await fs.openWrite(path)).getWriter();
    await writer.write(new TextEncoder().encode("partial"));
    await writer.abort(new Error("stop"));

    expect(await readFile(path, "utf8")).toBe("old");
    expect(await readdir(dir)).toEqual(["a.txt"]);
  });

  it("reads a large file in chunks of at most 1 MiB", async () => {
    const path = join(dir, "big");
    const size = 20 * 1024 * 1024 + 5;
    await writeFile(path, Buffer.alloc(size, 7));

    const reader = (await fs.openRead(path)).getReader();
    const sizes: number[] = [];
    for (let chunk = await reader.read(); !chunk.done; chunk = await reader.read()) {
      sizes.push(chunk.value.byteLength);
    }

    expect(Math.max(...sizes)).toBe(1024 * 1024);
    expect(sizes.reduce((sum, n) => sum + n, 0)).toBe(size);
  });

  it("reports size, kind and modification time", async () => {
    const path = join(dir, "a.txt");
    await writeFile(path, "hello");
    const mtime = new Date("2026-01-02T03:04:05.000Z");
    await utimes(path, mtime, mtime);

    expect(await fs.stat(path)).toEqual({ path, size: 5, isDir: false, lastModified: mtime });
    expect(await fs.stat(dir)).toMatchObject({ path: dir, size: null, isDir: true });
  });

  it("lists the direct children with their kind", async () => {
    await writeFile(join(dir, "a.txt"), "x");
    await mkdir(join(dir, "sub"));
    await writeFile(join(dir, "sub", "deep.txt"), "y");

    const entries = [];
    for await (const entry of fs.list(dir)) entries.push(entry);

    expect(entries.map(({ path, isDir }) => [path, isDir]).sort()).toEqual([
      [join(dir, "a.txt"), false],
      [join(dir, "sub"), true],
    ]);
  });

  it("checks existence without throwing for a missing path", async () => {
    await writeFile(join(dir, "a.txt"), "x");

    expect(await fs.exists(join(dir, "a.txt"))).toBe(true);
    expect(await fs.exists(dir)).toBe(true);
    expect(await fs.exists(join(dir, "missing"))).toBe(false);
    expect(await fs.exists(join(dir, "a.txt", "below"))).toBe(false);
  });

  it("creates directories with their parents and honors existOk", async () => {
    const path = join(dir, "a", "b");

    await fs.mkdir(path);
    expect((await stat(path)).isDirectory()).toBe(true);

    await fs.mkdir(path, { existOk: true });
    await expect(fs.mkdir(path)).rejects.toMatchObject({
      name: "StorageError",
      code: "AlreadyExists",
      message: `Already exists: ${path}`,
    });
  });

  it("copies a file and a directory", async () => {
    await mkdir(join(dir, "src", "inner"), { recursive: true });
    await writeFile(join(dir, "src", "inner", "a.txt"), "x");
    await writeFile(join(dir, "one.txt"), "1");

    await fs.copy(join(dir, "one.txt"), join(dir, "two.txt"));
    await fs.copy(join(dir, "src"), join(dir, "dst"));

    expect(await readFile(join(dir, "one.txt"), "utf8")).toBe("1");
    expect(await readFile(join(dir, "two.txt"), "utf8")).toBe("1");
    expect(await readFile(join(dir, "dst", "inner", "a.txt"), "utf8")).toBe("x");
  });

  it("moves a file", async () => {
    await writeFile(join(dir, "one.txt"), "1");

    await fs.move(join(dir, "one.txt"), join(dir, "two.txt"));

    expect(await readdir(dir)).toEqual(["two.txt"]);
  });

  it("deletes a file, an empty directory and, with recursive, a directory tree", async () => {
    await writeFile(join(dir, "a.txt"), "x");
    await mkdir(join(dir, "empty"));
    await mkdir(join(dir, "tree", "deep"), { recursive: true });
    await writeFile(join(dir, "tree", "deep", "b.txt"), "y");

    await fs.delete(join(dir, "a.txt"));
    await fs.delete(join(dir, "empty"));
    await expect(fs.delete(join(dir, "tree"))).rejects.toMatchObject({
      message: `Directory not empty: ${join(dir, "tree")}`,
    });
    await fs.delete(join(dir, "tree"), { recursive: true });

    expect(await readdir(dir)).toEqual([]);
  });

  it("throws StorageNotFoundError naming the path for a missing path", async () => {
    const missing = join(dir, "missing");
    const calls: [string, () => Promise<unknown>][] = [
      ["stat", () => fs.stat(missing)],
      ["openRead", () => fs.openRead(missing)],
      ["delete", () => fs.delete(missing)],
      ["copy", () => fs.copy(missing, join(dir, "x"))],
      ["move", () => fs.move(missing, join(dir, "x"))],
      ["list", async () => fs.list(missing)[Symbol.asyncIterator]().next()],
      ["openWrite below a missing directory", () => fs.openWrite(join(missing, "x"))],
    ];

    for (const [name, call] of calls) {
      const failure = await call().catch((error: unknown) => error);
      expect(failure, name).toBeInstanceOf(StorageNotFoundError);
      expect((failure as Error).message, name).toContain(missing);
      expect(failure).toMatchObject({ code: "NotFound" });
    }
  });

  it("refuses to write to a path that ends with a slash", async () => {
    await expect(fs.openWrite(`${dir}/sub/`)).rejects.toBeInstanceOf(StorageError);
  });

  it("reports a path below a regular file as a StorageError with code Other", async () => {
    await writeFile(join(dir, "file"), "x");

    await expect(fs.openWrite(join(dir, "file", "below"))).rejects.toMatchObject({
      name: "StorageError",
      code: "Other",
      message: `Not a directory: ${join(dir, "file", "below")}`,
    });
  });
});
