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

import type { JsonValue } from "./client-types.js";
import { isPlainRecord } from "./dag.js";
import {
  describeType,
  ENCODE_ENVELOPE,
  toPlainJson,
  type EnvelopeEncodable,
} from "./plain-json.js";
import { resolveFileSystem, type FileInfo, type ResolvedPath } from "./storage.js";
import { guardReadable, guardWritable, readAll, writeAll } from "./storage-stream.js";
import { findTaskSignal } from "./task.js";

/** The class name Python's serde gives `airflow.sdk.ObjectStoragePath`. */
export const OBJECT_STORAGE_PATH_CLASSNAME = "airflow.sdk.io.path.ObjectStoragePath";

const ENVELOPE_VERSION = 1;

/** Schemes that name a location by path alone, so a path on them has no container. */
const CONTAINERLESS_PROTOCOLS = new Set(["file", "memory"]);

const URL_PATTERN = /^([A-Za-z][A-Za-z0-9+.-]*):\/\/([^/]*)(\/.*)?$/s;

export interface ObjectStoragePathOptions {
  /** The Airflow connection to use. It takes precedence over a connection ID in the URL. */
  connId?: string;
  /** Options for the storage service. Every value has to be JSON. */
  storageOptions?: Record<string, unknown>;
}

/** What a path is pushed as, and what a Python `ObjectStoragePath` serializes to. */
export interface ObjectStoragePathEnvelope {
  __classname__: "airflow.sdk.io.path.ObjectStoragePath";
  __version__: 1;
  __data__: { path: string; conn_id: string | null; kwargs: Record<string, unknown> };
}

/**
 * A location in object storage, such as `s3://aws_default@bucket/key`.
 *
 * It parses `scheme://[conn_id@]container/key` as Python's `ObjectStoragePath` does and never
 * touches the network, so a Dag definition can build one while it is read. A task that returns a
 * path pushes it as the XCom a Python `ObjectStoragePath` pushes, and a path a Python task
 * returned arrives as an `ObjectStoragePath`.
 *
 * `file` and `memory` paths have no container: `key` holds the whole path without its leading
 * slash.
 *
 * The I/O methods use the backend for the path's scheme, looked up on the first call: one passed to
 * {@link registerStorageBackend}, the built-in `file` backend, then the
 * `@apache-airflow/ts-sdk-storage` package. A backend that needs a connection reads it through the
 * running task's client, so such a path works inside a task only.
 *
 * Inside a task, an I/O call stops when the task's signal aborts: a buffered call throws the
 * signal's reason before it starts, and a stream errors with it at its next chunk or when it is
 * closed, so an aborted write commits nothing. A native call that is already running cannot be
 * interrupted.
 *
 * @throws NoStorageBackendError from an I/O method when no backend serves the scheme.
 * @throws StorageNotFoundError from an I/O method on a path that does not exist.
 * @throws StorageError from an I/O method for any other storage failure.
 */
export class ObjectStoragePath implements EnvelopeEncodable {
  readonly protocol: string;
  readonly connId: string | null;
  readonly container: string;
  /** The path inside the container, without leading slashes. */
  readonly key: string;
  readonly storageOptions: Readonly<Record<string, unknown>>;

  /**
   * @param url `scheme://[conn_id@]container/key`, or an absolute local path such as `/tmp/x`.
   * @throws TypeError when `url` has no scheme and is not an absolute path.
   */
  constructor(url: string, options: ObjectStoragePathOptions = {}) {
    const parsed = parseUrl(url);
    const connId = options.connId === undefined ? parsed.connId : options.connId || null;
    if (connId?.includes("/")) {
      throw new RangeError(`The connection ID "${connId}" of an ObjectStoragePath has a "/"`);
    }
    const storageOptions = options.storageOptions ?? {};
    if (!isPlainRecord(storageOptions)) {
      throw new TypeError(
        `storageOptions of an ObjectStoragePath must be a plain object, not ${describeType(storageOptions)}`,
      );
    }
    this.protocol = parsed.protocol;
    this.connId = connId;
    this.container = parsed.container;
    this.key = parsed.key;
    this.storageOptions = freezeDeep(
      toPlainJson(storageOptions, "storageOptions of an ObjectStoragePath") as Record<
        string,
        unknown
      >,
    );
  }

  /** The last segment of the key, or `""` for the root of a container. */
  get name(): string {
    const key = trimTrailingSlashes(this.key);
    return key.slice(key.lastIndexOf("/") + 1);
  }

  /** The path one segment up, on the same connection. The root is its own parent. */
  get parent(): ObjectStoragePath {
    const key = trimTrailingSlashes(this.key);
    return this.#withKey(trimTrailingSlashes(key.slice(0, Math.max(key.lastIndexOf("/"), 0))));
  }

  /**
   * The path below this one. A part must be relative and may not hold `..`, because an object key
   * is not a file tree.
   *
   * @throws RangeError for a part that starts with `/` or holds a `..` segment.
   */
  join(...parts: string[]): ObjectStoragePath {
    let key = this.key;
    for (const part of parts) {
      if (part.startsWith("/")) {
        throw new RangeError(`join() takes relative parts, but "${part}" starts with "/"`);
      }
      if (part.split("/").includes("..")) {
        throw new RangeError(`join() does not take ".." segments, but got "${part}"`);
      }
      if (part !== "") key = key === "" ? part : `${trimTrailingSlashes(key)}/${part}`;
    }
    return key === this.key ? this : this.#withKey(key);
  }

  toString(): string {
    return formatUrl(this.protocol, this.connId, this.container, this.key);
  }

  toJSON(): ObjectStoragePathEnvelope {
    return {
      __classname__: OBJECT_STORAGE_PATH_CLASSNAME,
      __version__: ENVELOPE_VERSION,
      __data__: {
        path: this.toString(),
        conn_id: this.connId,
        kwargs: structuredClone(this.storageOptions),
      },
    };
  }

  [ENCODE_ENVELOPE](): JsonValue {
    return this.toJSON() as unknown as JsonValue;
  }

  /**
   * Read the envelope Python's serde writes for an `ObjectStoragePath`.
   *
   * @throws Error when the envelope is of a newer version than this SDK reads.
   * @throws TypeError when it is not an envelope of this class.
   */
  static fromJSON(envelope: ObjectStoragePathEnvelope): ObjectStoragePath {
    const value: unknown = envelope;
    if (!isPlainRecord(value) || value["__classname__"] !== OBJECT_STORAGE_PATH_CLASSNAME) {
      throw new TypeError(`Not an envelope of ${OBJECT_STORAGE_PATH_CLASSNAME}`);
    }
    const version = value["__version__"];
    if (typeof version !== "number" || !Number.isInteger(version) || version < 1) {
      throw new TypeError(
        `The ObjectStoragePath envelope has no valid "__version__", got ${describeType(version)}`,
      );
    }
    if (version > ENVELOPE_VERSION) {
      throw new Error(
        `ObjectStoragePath envelope version ${version} is newer than this SDK supports (${ENVELOPE_VERSION})`,
      );
    }
    const data = value["__data__"];
    if (!isPlainRecord(data)) {
      throw new TypeError('The ObjectStoragePath envelope has no "__data__" object');
    }
    const { path, conn_id: connId, kwargs } = data;
    if (typeof path !== "string") {
      throw new TypeError('The ObjectStoragePath envelope has no string "path"');
    }
    if (connId !== undefined && connId !== null && typeof connId !== "string") {
      throw new TypeError('The "conn_id" of an ObjectStoragePath envelope is not a string');
    }
    if (kwargs !== undefined && kwargs !== null && !isPlainRecord(kwargs)) {
      throw new TypeError('The "kwargs" of an ObjectStoragePath envelope is not an object');
    }
    return new ObjectStoragePath(path, {
      ...(typeof connId === "string" && { connId }),
      storageOptions: kwargs ?? {},
    });
  }

  /** Whether the path exists. A missing path is `false`, not an error. */
  async exists(): Promise<boolean> {
    const { fs, fsPath } = await this.#resolve();
    return fs.exists(fsPath);
  }

  /** @throws StorageNotFoundError when the path does not exist. */
  async stat(): Promise<FileInfo> {
    const { fs, fsPath } = await this.#resolve();
    return fs.stat(fsPath);
  }

  /** The direct children of a directory, on the same connection. */
  async *iterdir(): AsyncIterable<ObjectStoragePath> {
    const { fs, fsPath } = await this.#resolve();
    for await (const entry of fs.list(fsPath)) {
      findTaskSignal()?.throwIfAborted();
      yield this.join(trimTrailingSlashes(entry.path).split("/").pop() ?? "");
    }
  }

  /** The whole content. Use {@link openRead} for a large object. */
  async readBytes(): Promise<Uint8Array> {
    return readAll(await this.openRead());
  }

  async writeBytes(data: Uint8Array): Promise<void> {
    await writeAll(await this.openWrite(), data);
  }

  /** The content decoded as UTF-8. */
  async readText(): Promise<string> {
    return new TextDecoder("utf-8", { ignoreBOM: true }).decode(await this.readBytes());
  }

  async writeText(text: string): Promise<void> {
    await this.writeBytes(new TextEncoder().encode(text));
  }

  /** A stream of the content in chunks of at most 1 MiB. */
  async openRead(): Promise<ReadableStream<Uint8Array>> {
    const { fs, fsPath } = await this.#resolve();
    const stream = await fs.openRead(fsPath);
    const signal = findTaskSignal();
    return signal === undefined ? stream : guardReadable(stream, signal);
  }

  /**
   * A stream that writes the content. Nothing is committed until it is closed, and aborting it
   * commits nothing. A service that uploads in parts may leave an incomplete upload behind.
   */
  async openWrite(): Promise<WritableStream<Uint8Array>> {
    const { fs, fsPath } = await this.#resolve();
    const stream = await fs.openWrite(fsPath);
    const signal = findTaskSignal();
    return signal === undefined ? stream : guardWritable(stream, signal);
  }

  /**
   * Create a directory and its parents. An object store has no directories, so it does nothing
   * there.
   *
   * @param options.existOk Do not throw when the directory exists. Defaults to `false`.
   * @throws StorageError with code `AlreadyExists` when the directory exists and `existOk` is not set.
   */
  async mkdir(options: { existOk?: boolean } = {}): Promise<void> {
    const { fs, fsPath } = await this.#resolve();
    await fs.mkdir(fsPath, { existOk: options.existOk ?? false });
  }

  /**
   * Delete the file, or the directory when `recursive` is set.
   *
   * @throws StorageNotFoundError when the path does not exist.
   */
  async unlink(options: { recursive?: boolean } = {}): Promise<void> {
    const { fs, fsPath } = await this.#resolve();
    await fs.delete(fsPath, { recursive: options.recursive ?? false });
  }

  /**
   * Copy to `dst`, which may be on another service or connection. Across two file systems the
   * content streams through, so it is never held whole in memory.
   */
  async copy(dst: ObjectStoragePath): Promise<void> {
    const [src, target] = await this.#resolveBoth(dst);
    if (src.fs === target.fs) await src.fs.copy(src.fsPath, target.fsPath);
    else await this.#streamTo(dst);
  }

  /** Move to `dst`, which may be on another service or connection. */
  async move(dst: ObjectStoragePath): Promise<void> {
    const [src, target] = await this.#resolveBoth(dst);
    if (src.fs === target.fs) {
      await src.fs.move(src.fsPath, target.fsPath);
    } else {
      await this.#streamTo(dst);
      await src.fs.delete(src.fsPath);
    }
  }

  async #resolve(): Promise<ResolvedPath> {
    findTaskSignal()?.throwIfAborted();
    return resolveFileSystem(this);
  }

  async #streamTo(dst: ObjectStoragePath): Promise<void> {
    const source = await this.openRead();
    let sink: WritableStream<Uint8Array>;
    try {
      sink = await dst.openWrite();
    } catch (error) {
      await source.cancel(error).catch(() => undefined);
      throw error;
    }
    await source.pipeTo(sink);
  }

  async #resolveBoth(dst: ObjectStoragePath): Promise<[ResolvedPath, ResolvedPath]> {
    if (!(dst instanceof ObjectStoragePath)) {
      throw new TypeError(`The destination must be an ObjectStoragePath, not ${describeType(dst)}`);
    }
    return [await this.#resolve(), await dst.#resolve()];
  }

  #withKey(key: string): ObjectStoragePath {
    return new ObjectStoragePath(formatUrl(this.protocol, null, this.container, key), {
      connId: this.connId ?? "",
      storageOptions: this.storageOptions,
    });
  }
}

interface ParsedUrl {
  readonly protocol: string;
  readonly connId: string | null;
  readonly container: string;
  readonly key: string;
}

function parseUrl(url: string): ParsedUrl {
  if (typeof url !== "string") {
    throw new TypeError(`An ObjectStoragePath takes a string URL, not ${describeType(url)}`);
  }
  if (url.startsWith("/")) {
    return { protocol: "file", connId: null, container: "", key: trimLeadingSlashes(url) };
  }
  const match = URL_PATTERN.exec(url);
  if (match === null) {
    throw new TypeError(
      `"${url}" is not an object storage URL; use scheme://[conn_id@]container/key or an absolute path`,
    );
  }
  const [, scheme = "", authority = "", path = ""] = match;
  const at = authority.lastIndexOf("@");
  const protocol = scheme.toLowerCase();
  const host = authority.slice(at + 1);
  const connId = authority.slice(0, Math.max(at, 0)) || null;
  return CONTAINERLESS_PROTOCOLS.has(protocol)
    ? { protocol, connId, container: "", key: trimLeadingSlashes(host + path) }
    : { protocol, connId, container: host, key: trimLeadingSlashes(path) };
}

function formatUrl(
  protocol: string,
  connId: string | null,
  container: string,
  key: string,
): string {
  const authority = connId === null ? container : `${connId}@${container}`;
  return `${protocol}://${authority}/${key}`;
}

function trimLeadingSlashes(value: string): string {
  return value.replace(/^\/+/, "");
}

function trimTrailingSlashes(value: string): string {
  return value.replace(/\/+$/, "");
}

function freezeDeep<T>(value: T): T {
  if (typeof value === "object" && value !== null) {
    for (const item of Object.values(value)) freezeDeep(item);
    Object.freeze(value);
  }
  return value;
}
