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

import type { TaskClient } from "../../src/sdk/client.js";
import type { FileInfo, FileSystem, StorageBackend, StorageEnv } from "../../src/sdk/storage.js";
import { StorageNotFoundError } from "../../src/sdk/storage.js";
import type { TaskContext, TaskScope } from "../../src/sdk/task.js";

export interface FakeStore {
  readonly backend: StorageBackend;
  /** Committed objects by file system path. */
  readonly files: Map<string, Uint8Array>;
  /** Every `getFs` call as `[connId, storageOptions]`. */
  readonly getFsCalls: [string | null, Readonly<Record<string, unknown>>][];
  /** The size of every chunk written, in order. */
  readonly writtenChunks: number[];
  readonly closedWrites: string[];
  readonly abortedWrites: string[];
  readonly env: StorageEnv[];
  /** Called after each chunk is written, with the number of chunks written so far. */
  onWrite: (count: number) => void;
  /** Called once a write stream is open, before the caller gets it. */
  onOpenWrite: (path: string) => void;
}

/** An in-memory backend that serves `schemes`, keeping committed objects in `files`. */
export function fakeStore(...schemes: string[]): FakeStore {
  const store: FakeStore = {
    files: new Map(),
    getFsCalls: [],
    writtenChunks: [],
    closedWrites: [],
    abortedWrites: [],
    env: [],
    onWrite: () => undefined,
    onOpenWrite: () => undefined,
    backend: {
      schemes,
      async getFs(connId, storageOptions, env) {
        store.getFsCalls.push([connId, storageOptions]);
        store.env.push(env);
        return fileSystem(store);
      },
    },
  };
  return store;
}

function fileSystem(store: FakeStore): FileSystem {
  const info = (path: string): FileInfo => {
    const data = store.files.get(path);
    return data === undefined
      ? { path, size: null, isDir: true, lastModified: null }
      : { path, size: data.byteLength, isDir: false, lastModified: null };
  };
  const isDir = (path: string) => {
    const prefix = path.endsWith("/") ? path : `${path}/`;
    return [...store.files.keys()].some((key) => key.startsWith(prefix));
  };
  const missing = (path: string) => new StorageNotFoundError(`No such object: ${path}`);
  return {
    async stat(path) {
      if (!store.files.has(path) && !isDir(path)) throw missing(path);
      return info(path);
    },
    async exists(path) {
      return store.files.has(path) || isDir(path);
    },
    async *list(path) {
      const prefix = path.endsWith("/") ? path : `${path}/`;
      const children = new Set<string>();
      for (const key of store.files.keys()) {
        if (key.startsWith(prefix)) children.add(prefix + key.slice(prefix.length).split("/")[0]);
      }
      for (const child of children) yield info(child);
    },
    async openRead(path) {
      const data = store.files.get(path);
      if (data === undefined) throw missing(path);
      let offset = 0;
      return new ReadableStream<Uint8Array>({
        pull(controller) {
          if (offset >= data.byteLength) return controller.close();
          controller.enqueue(data.subarray(offset, (offset += 1024 * 1024)));
        },
      });
    },
    async openWrite(path) {
      const chunks: Uint8Array[] = [];
      store.onOpenWrite(path);
      return new WritableStream<Uint8Array>({
        write(chunk) {
          store.writtenChunks.push(chunk.byteLength);
          chunks.push(chunk);
          store.onWrite(store.writtenChunks.length);
        },
        close() {
          store.closedWrites.push(path);
          store.files.set(path, Buffer.concat(chunks));
        },
        abort() {
          store.abortedWrites.push(path);
        },
      });
    },
    async delete(path, options) {
      if (store.files.delete(path)) return;
      if (!options?.recursive || !isDir(path)) throw missing(path);
      for (const key of [...store.files.keys()])
        if (key.startsWith(`${path}/`)) store.files.delete(key);
    },
    async mkdir() {},
    async copy(src, dst) {
      const data = store.files.get(src);
      if (data === undefined) throw missing(src);
      store.files.set(dst, data);
    },
    async move(src, dst) {
      const data = store.files.get(src);
      if (data === undefined) throw missing(src);
      store.files.delete(src);
      store.files.set(dst, data);
    },
  };
}

/** A task scope with `signal`, for code that reads only the signal and the client. */
export function scopeWith(signal: AbortSignal, client: Partial<TaskClient> = {}): TaskScope {
  return { ctx: { signal } as TaskContext, client: client as TaskClient };
}
