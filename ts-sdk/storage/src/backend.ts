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

import type {
  ConnectionResult,
  FileInfo,
  FileSystem,
  StorageBackend,
  StorageEnv,
} from "@apache-airflow/ts-sdk";
import type { Metadata, Operator } from "opendal";

import { isNotFound, translateError } from "./errors.js";
import { ServiceConfigError } from "./connection.js";

/** The `opendal` version this package is tested with. A bundle needs it installed next to it. */
export const OPENDAL_VERSION = "0.49.13";

const READ_CHUNK_SIZE = 1024 * 1024;
const WRITE_CHUNK_SIZE = 8n * 1024n * 1024n;

/** Maps Airflow connections to one OpenDAL service. */
export interface OpenDalService {
  /** The URL schemes the service answers to, such as `s3`, `s3a` and `s3n`. */
  readonly schemes: readonly string[];
  /** The OpenDAL scheme, such as `s3` or `memory`. */
  readonly service: string;
  /** The connection types the service accepts. A service that takes no connection lists none. */
  readonly connTypes: readonly string[];
  /** The service has no containers (buckets), so a path is absolute, as in `memory:///a/b`. */
  readonly containerless?: boolean;
  /** The service has real directories, so `mkdir` creates one. An object store has none. */
  readonly directories?: boolean;
  /**
   * The OpenDAL options for one container. Throw a {@link ServiceConfigError} for a connection
   * or an option the service cannot use.
   */
  config(
    conn: ConnectionResult | null,
    container: string,
    storageOptions: Readonly<Record<string, unknown>>,
  ): Record<string, string>;
}

/** A {@link StorageBackend} that serves `service` through OpenDAL. */
export function openDalBackend(service: OpenDalService): StorageBackend {
  return {
    schemes: service.schemes,
    async getFs(connId, storageOptions, env) {
      const conn = await connectionFor(service, connId, env);
      const { Operator } = await loadOpenDal(env);
      return new OpenDalFileSystem(service, conn, storageOptions, env, Operator);
    },
  };
}

async function connectionFor(
  service: OpenDalService,
  connId: string | null,
  env: StorageEnv,
): Promise<ConnectionResult | null> {
  if (connId === null) return null;
  if (service.connTypes.length === 0) {
    throw new env.errors.Storage(
      `The ${service.service} storage backend takes no connection, but the path uses "${connId}"`,
      "InvalidConfig",
    );
  }
  const conn = await env.getConnection(connId);
  if (!service.connTypes.includes(conn.type)) {
    throw new env.errors.Storage(
      `Connection "${connId}" has type "${conn.type}"; the ${service.service} storage backend accepts: ${service.connTypes.join(", ")}`,
      "InvalidConfig",
    );
  }
  return conn;
}

async function loadOpenDal(env: StorageEnv): Promise<typeof import("opendal")> {
  try {
    return await import("opendal");
  } catch (error) {
    throw new env.errors.Storage(
      `opendal is not installed next to the bundle; run npm install opendal@${OPENDAL_VERSION} --prefix <bundle dir>`,
      "InvalidConfig",
      { cause: error },
    );
  }
}

interface Location {
  readonly op: Operator;
  readonly container: string;
  /** The OpenDAL path: no leading slash, and `/` for the root of the container. */
  readonly key: string;
}

class OpenDalFileSystem implements FileSystem {
  readonly #service: OpenDalService;
  readonly #conn: ConnectionResult | null;
  readonly #options: Readonly<Record<string, unknown>>;
  readonly #env: StorageEnv;
  readonly #Operator: typeof Operator;
  readonly #operators = new Map<string, Operator>();

  constructor(
    service: OpenDalService,
    conn: ConnectionResult | null,
    options: Readonly<Record<string, unknown>>,
    env: StorageEnv,
    operator: typeof Operator,
  ) {
    this.#service = service;
    this.#conn = conn;
    this.#options = options;
    this.#env = env;
    this.#Operator = operator;
  }

  async stat(path: string): Promise<FileInfo> {
    const { op, key } = this.#locate(path);
    if (key === "/") return directoryInfo(path);
    if (key.endsWith("/")) return this.#info(path, await this.#call(path, () => op.stat(key)));
    try {
      return this.#info(path, await op.stat(key));
    } catch (error) {
      if (!isNotFound(error)) throw this.#translate(error, path);
      // A prefix is a directory in an object store, but only when it ends with a slash.
      return this.#info(path, await this.#call(path, () => op.stat(`${key}/`)));
    }
  }

  async exists(path: string): Promise<boolean> {
    try {
      await this.stat(path);
      return true;
    } catch (error) {
      if (error instanceof this.#env.errors.NotFound) return false;
      throw error;
    }
  }

  async *list(path: string): AsyncIterable<FileInfo> {
    const { op, container, key } = this.#locate(path);
    const dir = directoryKey(key);
    const lister = await this.#call(path, () => op.lister(dir));
    let count = 0;
    for (;;) {
      const entry = await this.#call(path, () => lister.next());
      if (entry === null) break;
      // Some services list the directory itself first.
      if (entry.path() === dir) continue;
      count += 1;
      yield this.#info(`${container}/${entry.path()}`, entry.metadata());
    }
    if (count === 0 && !(await this.stat(path)).isDir) {
      throw new this.#env.errors.Storage(`Not a directory: ${path}`);
    }
  }

  async openRead(path: string): Promise<ReadableStream<Uint8Array>> {
    const { op, key } = this.#locate(path);
    if (key.endsWith("/")) {
      throw new this.#env.errors.Storage(`Cannot read a directory path: ${path}`);
    }
    const reader = await this.#call(path, () => op.reader(key));
    const buffer = Buffer.allocUnsafe(READ_CHUNK_SIZE);
    const readChunk = async (): Promise<Uint8Array | null> => {
      const size = Number(await this.#call(path, () => reader.read(buffer)));
      return size === 0 ? null : Uint8Array.from(buffer.subarray(0, size));
    };
    // OpenDAL opens a reader without touching the object, so read the first chunk to learn now
    // whether it exists.
    let next: Uint8Array | null | undefined = await readChunk();
    return new ReadableStream<Uint8Array>(
      {
        pull: async (controller) => {
          const chunk = next === undefined ? await readChunk() : next;
          next = undefined;
          if (chunk === null) controller.close();
          else controller.enqueue(chunk);
        },
      },
      { highWaterMark: 0 },
    );
  }

  /** The object is committed on close. Aborting drops the writer, so nothing is committed. */
  async openWrite(path: string): Promise<WritableStream<Uint8Array>> {
    const { op, key } = this.#locate(path);
    if (key.endsWith("/")) {
      throw new this.#env.errors.Storage(`Cannot write to a directory path: ${path}`);
    }
    const options = op.capability().writeCanMulti ? { chunk: WRITE_CHUNK_SIZE } : undefined;
    const writer = await this.#call(path, () => op.writer(key, options));
    return new WritableStream<Uint8Array>({
      write: (chunk) =>
        this.#call(path, () =>
          writer.write(Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)),
        ),
      close: () => this.#call(path, () => writer.close()),
    });
  }

  async delete(path: string, options?: { recursive?: boolean }): Promise<void> {
    const { op, key } = this.#locate(path);
    // OpenDAL deletes a path that does not exist without complaint.
    const info = await this.stat(path);
    if (!info.isDir) {
      await this.#call(path, () => op.delete(key));
      return;
    }
    const dir = directoryKey(key);
    if (options?.recursive) {
      await this.#call(path, () => op.removeAll(dir));
    } else if (await this.#hasChildren(op, dir, path)) {
      throw new this.#env.errors.Storage(`Directory not empty: ${path}`);
    } else if (dir !== "/") {
      await this.#call(path, () => op.delete(dir));
    }
  }

  async mkdir(path: string, options?: { existOk?: boolean }): Promise<void> {
    const { op, key } = this.#locate(path);
    const dir = directoryKey(key);
    if (!options?.existOk && (await this.#isDirectory(op, dir, path))) {
      throw new this.#env.errors.Storage(`Already exists: ${path}`, "AlreadyExists");
    }
    if (this.#service.directories && dir !== "/") await this.#call(path, () => op.createDir(dir));
  }

  async copy(src: string, dst: string): Promise<void> {
    const from = this.#locate(src);
    const to = this.#locate(dst);
    if (from.container === to.container && from.op.capability().copy) {
      await this.#call(src, () => from.op.copy(from.key, to.key));
    } else {
      await this.#stream(src, dst);
    }
  }

  async move(src: string, dst: string): Promise<void> {
    const from = this.#locate(src);
    const to = this.#locate(dst);
    if (from.container === to.container && from.op.capability().rename) {
      await this.#call(src, () => from.op.rename(from.key, to.key));
      return;
    }
    await this.copy(src, dst);
    await this.#call(src, () => from.op.delete(from.key));
  }

  async #stream(src: string, dst: string): Promise<void> {
    const source = await this.openRead(src);
    let sink: WritableStream<Uint8Array>;
    try {
      sink = await this.openWrite(dst);
    } catch (error) {
      await source.cancel(error).catch(() => undefined);
      throw error;
    }
    await source.pipeTo(sink);
  }

  async #hasChildren(op: Operator, dir: string, path: string): Promise<boolean> {
    const lister = await this.#call(path, () => op.lister(dir));
    for (;;) {
      const entry = await this.#call(path, () => lister.next());
      if (entry === null) return false;
      if (entry.path() !== dir) return true;
    }
  }

  async #isDirectory(op: Operator, dir: string, path: string): Promise<boolean> {
    if (dir === "/") return true;
    try {
      return (await op.stat(dir)).isDirectory();
    } catch (error) {
      if (isNotFound(error)) return false;
      throw this.#translate(error, path);
    }
  }

  #locate(path: string): Location {
    let container = "";
    let key = path.replace(/^\/+/, "");
    if (!this.#service.containerless) {
      const slash = path.indexOf("/");
      container = slash === -1 ? path : path.slice(0, slash);
      key = slash === -1 ? "" : path.slice(slash + 1).replace(/^\/+/, "");
      if (container === "") {
        throw new this.#env.errors.Storage(
          `The path has no ${this.#service.service} container: ${path}`,
          "InvalidConfig",
        );
      }
    }
    return { op: this.#operator(container, path), container, key: key === "" ? "/" : key };
  }

  #info(path: string, metadata: Metadata): FileInfo {
    if (metadata.isDirectory()) return directoryInfo(path);
    const length = metadata.contentLength;
    if (length !== null && length > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new this.#env.errors.Storage(`The size of the object is too large to report: ${path}`);
    }
    const modified = metadata.lastModified;
    return {
      path,
      size: length === null ? null : Number(length),
      isDir: false,
      lastModified: modified === null ? null : new Date(modified),
    };
  }

  #operator(container: string, path: string): Operator {
    let op = this.#operators.get(container);
    if (op === undefined) {
      try {
        const config = this.#service.config(this.#conn, container, this.#options);
        op = new this.#Operator(this.#service.service, config);
      } catch (error) {
        if (error instanceof ServiceConfigError) {
          throw new this.#env.errors.Storage(error.message, "InvalidConfig", { cause: error });
        }
        throw this.#translate(error, path);
      }
      this.#operators.set(container, op);
    }
    return op;
  }

  async #call<T>(path: string, run: () => Promise<T>): Promise<T> {
    try {
      return await run();
    } catch (error) {
      throw this.#translate(error, path);
    }
  }

  #translate(error: unknown, path: string): unknown {
    return translateError(error, path, this.#env);
  }
}

function directoryKey(key: string): string {
  return key === "/" ? key : `${key.replace(/\/+$/, "")}/`;
}

function directoryInfo(path: string): FileInfo {
  return { path, size: null, isDir: true, lastModified: null };
}
