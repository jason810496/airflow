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

import { randomUUID } from "node:crypto";
import type { FileHandle } from "node:fs/promises";
import {
  copyFile,
  cp,
  lstat,
  mkdir,
  open,
  readdir,
  rename,
  rm,
  rmdir,
  stat,
  unlink,
} from "node:fs/promises";
import type { Stats } from "node:fs";
import { basename, dirname, join } from "node:path";

import type {
  FileInfo,
  FileSystem,
  StorageBackend,
  StorageEnv,
  StorageErrorCode,
} from "./storage.js";
import { CHUNK_SIZE } from "./storage-stream.js";

const REASONS: Readonly<Record<string, readonly [StorageErrorCode, string]>> = {
  ENOENT: ["NotFound", "No such file or directory"],
  EEXIST: ["AlreadyExists", "Already exists"],
  EACCES: ["PermissionDenied", "Permission denied"],
  EPERM: ["PermissionDenied", "Operation not permitted"],
  EISDIR: ["Other", "Is a directory"],
  ENOTDIR: ["Other", "Not a directory"],
  ENOTEMPTY: ["Other", "Directory not empty"],
};

/** The `file` scheme: local paths on `node:fs`. It takes no connection and no options. */
export const fileBackend: StorageBackend = {
  schemes: ["file"],
  getFs: async (_connId, _storageOptions, env) => new LocalFileSystem(env),
};

class LocalFileSystem implements FileSystem {
  readonly #env: StorageEnv;

  constructor(env: StorageEnv) {
    this.#env = env;
  }

  async stat(path: string): Promise<FileInfo> {
    return toInfo(path, await this.#call(path, () => stat(path)));
  }

  async exists(path: string): Promise<boolean> {
    try {
      await stat(path);
      return true;
    } catch (error) {
      const code = errnoCode(error);
      if (code === "ENOENT" || code === "ENOTDIR") return false;
      throw this.#translate(error, path);
    }
  }

  async *list(path: string): AsyncIterable<FileInfo> {
    const names = await this.#call(path, () => readdir(path));
    for (const name of names) {
      const child = join(path, name);
      let info: Stats;
      try {
        info = await stat(child);
      } catch (error) {
        if (errnoCode(error) === "ENOENT") continue;
        throw this.#translate(error, child);
      }
      yield toInfo(child, info);
    }
  }

  async openRead(path: string): Promise<ReadableStream<Uint8Array>> {
    const handle = await this.#call(path, () => open(path, "r"));
    const buffer = Buffer.allocUnsafe(CHUNK_SIZE);
    return new ReadableStream<Uint8Array>(
      {
        pull: async (controller) => {
          try {
            const { bytesRead } = await handle.read(buffer, 0, CHUNK_SIZE, null);
            if (bytesRead === 0) {
              await handle.close();
              controller.close();
            } else {
              controller.enqueue(new Uint8Array(buffer.subarray(0, bytesRead)));
            }
          } catch (error) {
            await handle.close().catch(() => undefined);
            throw this.#translate(error, path);
          }
        },
        cancel: () => handle.close(),
      },
      { highWaterMark: 0 },
    );
  }

  /** Writes to a temporary file beside `path` and renames it on close, so a failed write leaves no file. */
  async openWrite(path: string): Promise<WritableStream<Uint8Array>> {
    if (path.endsWith("/")) {
      throw new this.#env.errors.Storage(`Cannot write to a directory path: ${path}`);
    }
    const temp = join(dirname(path), `.${basename(path)}.${randomUUID()}.tmp`);
    const handle = await this.#call(path, () => open(temp, "w"));
    const discard = async () => {
      await handle.close().catch(() => undefined);
      await unlink(temp).catch(() => undefined);
    };
    return new WritableStream<Uint8Array>({
      write: async (chunk) => {
        try {
          await writeFully(handle, chunk);
        } catch (error) {
          await discard();
          throw this.#translate(error, path);
        }
      },
      close: async () => {
        try {
          await handle.close();
          await rename(temp, path);
        } catch (error) {
          await discard();
          throw this.#translate(error, path);
        }
      },
      abort: discard,
    });
  }

  async delete(path: string, options?: { recursive?: boolean }): Promise<void> {
    const info = await this.#call(path, () => lstat(path));
    if (!info.isDirectory()) {
      await this.#call(path, () => unlink(path));
    } else if (options?.recursive) {
      await this.#call(path, () => rm(path, { recursive: true }));
    } else {
      await this.#call(path, () => rmdir(path));
    }
  }

  async mkdir(path: string, options?: { existOk?: boolean }): Promise<void> {
    const created = await this.#call(path, () => mkdir(path, { recursive: true }));
    if (created === undefined && !options?.existOk) {
      throw new this.#env.errors.Storage(`Already exists: ${path}`, "AlreadyExists");
    }
  }

  async copy(src: string, dst: string): Promise<void> {
    const info = await this.#call(src, () => stat(src));
    if (info.isDirectory()) {
      await this.#call(dst, () => cp(src, dst, { recursive: true }));
    } else {
      await this.#call(dst, () => copyFile(src, dst));
    }
  }

  async move(src: string, dst: string): Promise<void> {
    try {
      await rename(src, dst);
    } catch (error) {
      if (errnoCode(error) !== "EXDEV") throw this.#translate(error, src);
      await this.copy(src, dst);
      await this.delete(src, { recursive: true });
    }
  }

  async #call<T>(path: string, run: () => Promise<T>): Promise<T> {
    try {
      return await run();
    } catch (error) {
      throw this.#translate(error, path);
    }
  }

  #translate(error: unknown, path: string): unknown {
    const reason = REASONS[errnoCode(error) ?? ""];
    if (reason === undefined) return error;
    const [code, text] = reason;
    const { NotFound, Storage } = this.#env.errors;
    return code === "NotFound"
      ? new NotFound(`${text}: ${path}`, { cause: error })
      : new Storage(`${text}: ${path}`, code, { cause: error });
  }
}

function errnoCode(error: unknown): string | undefined {
  const code = (error as { code?: unknown } | null)?.code;
  return typeof code === "string" ? code : undefined;
}

function toInfo(path: string, info: Stats): FileInfo {
  return {
    path,
    size: info.isDirectory() ? null : info.size,
    isDir: info.isDirectory(),
    lastModified: info.mtime,
  };
}

async function writeFully(handle: FileHandle, chunk: Uint8Array): Promise<void> {
  let offset = 0;
  while (offset < chunk.byteLength) {
    const { bytesWritten } = await handle.write(chunk, offset, chunk.byteLength - offset, null);
    offset += bytesWritten;
  }
}
