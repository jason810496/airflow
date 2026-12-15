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

import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { ObjectStoragePath } from "../../src/sdk/object-storage-path.js";
import {
  registerStorageBackend,
  resetStorage,
  StorageNotFoundError,
} from "../../src/sdk/storage.js";
import { runInTaskScope } from "../../src/sdk/task.js";
import { fakeStore, scopeWith, type FakeStore } from "./storage-fakes.js";

let dir: string;
let base: ObjectStoragePath;
let store: FakeStore;

beforeEach(async () => {
  resetStorage();
  dir = await mkdtemp(join(tmpdir(), "ts-sdk-storage-io-"));
  base = new ObjectStoragePath(`file://${dir}/`);
  store = fakeStore("memory");
  registerStorageBackend(store.backend);
});

afterEach(async () => {
  resetStorage();
  await rm(dir, { recursive: true, force: true });
});

const collect = async (path: ObjectStoragePath) => {
  const names: string[] = [];
  for await (const child of path.iterdir()) names.push(child.name);
  return names.sort();
};

describe("ObjectStoragePath I/O on local files", () => {
  it("writes and reads text and bytes", async () => {
    const path = base.join("a.txt");

    await path.writeText("héllo");
    expect(await path.readText()).toBe("héllo");
    expect(await path.readBytes()).toEqual(new TextEncoder().encode("héllo"));

    await path.writeBytes(new Uint8Array([0, 1, 2]));
    expect(await readFile(join(dir, "a.txt"))).toEqual(Buffer.from([0, 1, 2]));
  });

  it("keeps a byte order mark when it reads text", async () => {
    await writeFile(join(dir, "bom.txt"), "﻿x");

    expect(await base.join("bom.txt").readText()).toBe("﻿x");
  });

  it("reports existence, size and kind", async () => {
    const path = base.join("a.txt");
    expect(await path.exists()).toBe(false);

    await path.writeText("hello");

    expect(await path.exists()).toBe(true);
    expect(await path.stat()).toMatchObject({ size: 5, isDir: false });
    expect(await base.stat()).toMatchObject({ isDir: true });
  });

  it("creates a directory and honors existOk", async () => {
    const sub = base.join("a", "b");

    await sub.mkdir();
    await sub.mkdir({ existOk: true });

    await expect(sub.mkdir()).rejects.toMatchObject({ code: "AlreadyExists" });
  });

  it("lists children as paths on the same connection and options", async () => {
    await base.join("a.txt").writeText("x");
    await base.join("sub").mkdir();

    const children = [];
    for await (const child of base.iterdir()) children.push(child);

    expect(children.map(String).sort()).toEqual([`file://${dir}/a.txt`, `file://${dir}/sub`]);
    expect(children.every((child) => child instanceof ObjectStoragePath)).toBe(true);
  });

  it("copies, moves and deletes", async () => {
    const path = base.join("report.txt");
    await path.writeText("hello");

    await path.copy(base.join("copy.txt"));
    await base.join("copy.txt").move(base.join("moved.txt"));
    expect(await collect(base)).toEqual(["moved.txt", "report.txt"]);

    await base.join("moved.txt").unlink();
    expect(await collect(base)).toEqual(["report.txt"]);

    await base.join("tree", "deep").mkdir();
    await base.join("tree").unlink({ recursive: true });
    expect(await readdir(dir)).toEqual(["report.txt"]);
  });

  it("throws StorageNotFoundError for a missing path", async () => {
    const path = base.join("missing.txt");

    await expect(path.readText()).rejects.toBeInstanceOf(StorageNotFoundError);
    await expect(path.stat()).rejects.toBeInstanceOf(StorageNotFoundError);
    await expect(path.unlink()).rejects.toBeInstanceOf(StorageNotFoundError);
    await expect(path.copy(base.join("x"))).rejects.toBeInstanceOf(StorageNotFoundError);
    await expect(path.move(base.join("x"))).rejects.toBeInstanceOf(StorageNotFoundError);
  });
});

describe("copy and move across file systems", () => {
  it("streams a copy from a file to another backend in chunks of at most 1 MiB", async () => {
    const size = 5 * 1024 * 1024 + 3;
    await writeFile(join(dir, "big"), Buffer.alloc(size, 9));

    await base.join("big").copy(new ObjectStoragePath("memory:///dst/big"));

    expect(store.files.get("/dst/big")?.byteLength).toBe(size);
    expect(Math.max(...store.writtenChunks)).toBeLessThanOrEqual(1024 * 1024);
    expect(store.writtenChunks.length).toBeGreaterThan(5);
    expect(await base.join("big").exists()).toBe(true);
  });

  it("deletes the source after a streamed move", async () => {
    await base.join("a.txt").writeText("hello");

    await base.join("a.txt").move(new ObjectStoragePath("memory:///dst/a.txt"));

    expect(text(store.files.get("/dst/a.txt"))).toBe("hello");
    expect(await base.join("a.txt").exists()).toBe(false);
  });

  it("copies from another backend to a file", async () => {
    store.files.set("/src/a.txt", new TextEncoder().encode("from memory"));

    await new ObjectStoragePath("memory:///src/a.txt").copy(base.join("a.txt"));

    expect(await base.join("a.txt").readText()).toBe("from memory");
  });

  it("leaves the destination alone when the source is missing", async () => {
    await expect(
      new ObjectStoragePath("memory:///src/missing").copy(base.join("a.txt")),
    ).rejects.toBeInstanceOf(StorageNotFoundError);

    expect(await readdir(dir)).toEqual([]);
  });

  it("calls the backend's own copy and move when both paths share a file system", async () => {
    store.files.set("/a", new TextEncoder().encode("x"));

    await new ObjectStoragePath("memory:///a").copy(new ObjectStoragePath("memory:///b"));
    await new ObjectStoragePath("memory:///b").move(new ObjectStoragePath("memory:///c"));

    expect([...store.files.keys()].sort()).toEqual(["/a", "/c"]);
    expect(store.writtenChunks).toEqual([]);
  });

  it("rejects a destination that is not a path", async () => {
    await expect(base.copy("x" as unknown as ObjectStoragePath)).rejects.toThrow(TypeError);
  });
});

describe("the task's abort signal", () => {
  const reason = new Error("task aborted");
  const abortedScope = () => {
    const controller = new AbortController();
    controller.abort(reason);
    return scopeWith(controller.signal);
  };

  it("makes every buffered call throw the reason before it starts", async () => {
    store.files.set("/a", new TextEncoder().encode("x"));
    const path = new ObjectStoragePath("memory:///a");

    await runInTaskScope(abortedScope(), async () => {
      for (const call of [
        () => path.exists(),
        () => path.stat(),
        () => path.readBytes(),
        () => path.readText(),
        () => path.writeText("y"),
        () => path.openRead(),
        () => path.openWrite(),
        () => path.mkdir(),
        () => path.unlink(),
        () => path.copy(new ObjectStoragePath("memory:///b")),
        () => path.move(new ObjectStoragePath("memory:///b")),
        () => path.iterdir()[Symbol.asyncIterator]().next(),
      ]) {
        await expect(call()).rejects.toBe(reason);
      }
    });

    expect(store.getFsCalls).toEqual([]);
    expect([...store.files.keys()]).toEqual(["/a"]);
  });

  it("errors a read stream with the reason at the next chunk", async () => {
    store.files.set("/big", Buffer.alloc(3 * 1024 * 1024, 1));
    const controller = new AbortController();

    const failure = await runInTaskScope(scopeWith(controller.signal), async () => {
      const reader = (await new ObjectStoragePath("memory:///big").openRead()).getReader();
      expect((await reader.read()).value?.byteLength).toBe(1024 * 1024);
      controller.abort(reason);
      return reader.read().catch((error: unknown) => error);
    });

    expect(failure).toBe(reason);
  });

  it("aborts a write stream without committing it", async () => {
    const controller = new AbortController();

    const failure = await runInTaskScope(scopeWith(controller.signal), async () => {
      const writer = (await new ObjectStoragePath("memory:///out").openWrite()).getWriter();
      await writer.write(new Uint8Array(10));
      controller.abort(reason);
      return writer.write(new Uint8Array(10)).catch((error: unknown) => error);
    });

    expect(failure).toBe(reason);
    expect(store.abortedWrites).toEqual(["/out"]);
    expect(store.closedWrites).toEqual([]);
    expect(store.files.has("/out")).toBe(false);
  });

  it("stops a large writeBytes at the next chunk", async () => {
    const controller = new AbortController();
    const data = new Uint8Array(4 * 1024 * 1024);
    const path = new ObjectStoragePath("memory:///out");
    store.onWrite = (count) => {
      if (count === 1) controller.abort(reason);
    };

    const failure = await runInTaskScope(scopeWith(controller.signal), () =>
      path.writeBytes(data).catch((error: unknown) => error),
    );

    expect(failure).toBe(reason);
    expect(store.closedWrites).toEqual([]);
    expect(store.abortedWrites).toEqual(["/out"]);
  });

  it("aborts a write stream that is closed after the signal aborts", async () => {
    const controller = new AbortController();

    const failure = await runInTaskScope(scopeWith(controller.signal), async () => {
      const writer = (await new ObjectStoragePath("memory:///out").openWrite()).getWriter();
      await writer.write(new Uint8Array(10));
      controller.abort(reason);
      return writer.close().catch((error: unknown) => error);
    });

    expect(failure).toBe(reason);
    expect(store.abortedWrites).toEqual(["/out"]);
    expect(store.closedWrites).toEqual([]);
    expect(store.files.has("/out")).toBe(false);
  });

  it("commits nothing when the signal aborts after the last chunk of writeBytes", async () => {
    const controller = new AbortController();
    const path = new ObjectStoragePath("memory:///out");
    store.onWrite = () => controller.abort(reason);

    const failure = await runInTaskScope(scopeWith(controller.signal), () =>
      path.writeBytes(new Uint8Array(10)).catch((error: unknown) => error),
    );

    expect(failure).toBe(reason);
    expect(store.writtenChunks).toEqual([10]);
    expect(store.closedWrites).toEqual([]);
    expect(store.abortedWrites).toEqual(["/out"]);
    expect(store.files.has("/out")).toBe(false);
  });

  it("commits nothing for an empty writeBytes when the signal aborts as the stream opens", async () => {
    const controller = new AbortController();
    const path = new ObjectStoragePath("memory:///out");
    store.onOpenWrite = () => controller.abort(reason);

    const failure = await runInTaskScope(scopeWith(controller.signal), () =>
      path.writeBytes(new Uint8Array(0)).catch((error: unknown) => error),
    );

    expect(failure).toBe(reason);
    expect(store.writtenChunks).toEqual([]);
    expect(store.closedWrites).toEqual([]);
    expect(store.abortedWrites).toEqual(["/out"]);
    expect(store.files.has("/out")).toBe(false);
  });

  it("applies no signal outside a task", async () => {
    await new ObjectStoragePath("memory:///a").writeText("x");

    expect(await new ObjectStoragePath("memory:///a").readText()).toBe("x");
  });
});

function text(bytes: Uint8Array | undefined): string {
  return new TextDecoder().decode(bytes);
}
