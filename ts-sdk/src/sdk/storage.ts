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

import type { ConnectionResult } from "./client-types.js";
import { isPlainRecord } from "./dag.js";
import { getClient } from "./task.js";
import { fileBackend } from "./storage-file.js";

/** The package that serves `s3`, `gcs` and the other object stores. */
const STORAGE_PACKAGE = "@apache-airflow/ts-sdk-storage";

export interface FileInfo {
  /** The path the file system was asked about, or the path of the entry a listing found. */
  readonly path: string;
  /** The size in bytes, or `null` for a directory and for a store that does not report one. */
  readonly size: number | null;
  readonly isDir: boolean;
  readonly lastModified: Date | null;
}

/**
 * One storage service as a file system. Paths are `container/key` as in fsspec, and a path on a
 * service with no container is absolute (`/tmp/a.txt`). An error names the path it was given.
 */
export interface FileSystem {
  /** @throws StorageNotFoundError when `path` does not exist. */
  stat(path: string): Promise<FileInfo>;
  exists(path: string): Promise<boolean>;
  /** The direct children of a directory. @throws StorageNotFoundError when it does not exist. */
  list(path: string): AsyncIterable<FileInfo>;
  /** @throws StorageNotFoundError when `path` does not exist. */
  openRead(path: string): Promise<ReadableStream<Uint8Array>>;
  /** Nothing is committed until the stream is closed, and aborting it commits nothing. */
  openWrite(path: string): Promise<WritableStream<Uint8Array>>;
  /** @throws StorageNotFoundError when `path` does not exist. */
  delete(path: string, options?: { recursive?: boolean }): Promise<void>;
  /** A store with no directories does nothing. @throws StorageError with code `AlreadyExists`. */
  mkdir(path: string, options?: { existOk?: boolean }): Promise<void>;
  /** @throws StorageNotFoundError when `src` does not exist. */
  copy(src: string, dst: string): Promise<void>;
  /** @throws StorageNotFoundError when `src` does not exist. */
  move(src: string, dst: string): Promise<void>;
}

/** What the SDK hands a backend, so a backend package needs no run-time import of the SDK. */
export interface StorageEnv {
  /** Reads an Airflow connection of the running task. */
  getConnection(connId: string): Promise<ConnectionResult>;
  /** The classes a file system throws. */
  readonly errors: {
    readonly NotFound: typeof StorageNotFoundError;
    readonly Storage: typeof StorageError;
  };
}

/** Serves one storage service; `schemes` lists its aliases, such as `s3`, `s3a` and `s3n`. */
export interface StorageBackend {
  readonly schemes: readonly string[];
  /** Called once per connection and set of options in a process. */
  getFs(
    connId: string | null,
    storageOptions: Readonly<Record<string, unknown>>,
    env: StorageEnv,
  ): Promise<FileSystem>;
}

export type StorageErrorCode =
  "NotFound" | "AlreadyExists" | "PermissionDenied" | "Unsupported" | "InvalidConfig" | "Other";

/** A storage call failed. `code` says how, whichever service raised it. */
export class StorageError extends Error {
  constructor(
    message: string,
    public readonly code: StorageErrorCode = "Other",
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = "StorageError";
  }
}

/** A path does not exist. */
export class StorageNotFoundError extends StorageError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, "NotFound", options);
    this.name = "StorageNotFoundError";
  }
}

/**
 * No backend serves the scheme of a path. `served` lists the schemes that do have a backend, and
 * is given once the storage package is installed.
 */
export class NoStorageBackendError extends Error {
  constructor(
    public readonly scheme: string,
    served?: readonly string[],
  ) {
    super(
      served === undefined
        ? `No storage backend for "${scheme}://". Install ${STORAGE_PACKAGE} next to the bundle ` +
            `(npm install ${STORAGE_PACKAGE}), or call registerStorageBackend(...) first.`
        : `No storage backend for "${scheme}://". Schemes with a backend: ${served.join(", ")}. ` +
            `Call registerStorageBackend(...) first to serve another one.`,
    );
    this.name = "NoStorageBackendError";
  }
}

/**
 * Serve the schemes of `backend`, replacing any backend registered for them. A path uses it from
 * its next I/O call on.
 */
export function registerStorageBackend(backend: StorageBackend): void {
  for (const scheme of backend.schemes) registered.set(scheme.toLowerCase(), backend);
}

/** What a path needs for one I/O call. */
export interface ResolvedPath {
  readonly fs: FileSystem;
  /** The path in the form `fs` takes. */
  readonly fsPath: string;
}

/** The parts of an `ObjectStoragePath` that picking a file system reads. */
export interface StorageLocation {
  readonly protocol: string;
  readonly connId: string | null;
  readonly container: string;
  readonly key: string;
  readonly storageOptions: Readonly<Record<string, unknown>>;
}

/** The file system of `path` and the path to hand it, loading the storage package if needed. */
export async function resolveFileSystem(path: StorageLocation): Promise<ResolvedPath> {
  const backend = await findBackend(path.protocol);
  const fsPath = path.container === "" ? `/${path.key}` : `${path.container}/${path.key}`;
  return { fs: await fileSystemFor(backend, path), fsPath };
}

const registered = new Map<string, StorageBackend>();
const builtIn = new Map<string, StorageBackend>([["file", fileBackend]]);
let fileSystems = new WeakMap<StorageBackend, Map<string, Promise<FileSystem>>>();

const STORAGE_ENV: StorageEnv = {
  getConnection: (connId) => getClient().getConnectionOrThrow(connId),
  errors: { NotFound: StorageNotFoundError, Storage: StorageError },
};

async function findBackend(scheme: string): Promise<StorageBackend> {
  const found = registered.get(scheme) ?? builtIn.get(scheme);
  if (found) return found;
  await loadStoragePackage();
  const loaded = registered.get(scheme);
  if (loaded) return loaded;
  throw new NoStorageBackendError(
    scheme,
    storagePackageFound ? [...builtIn.keys(), ...registered.keys()] : undefined,
  );
}

function fileSystemFor(backend: StorageBackend, path: StorageLocation): Promise<FileSystem> {
  let perBackend = fileSystems.get(backend);
  if (perBackend === undefined) fileSystems.set(backend, (perBackend = new Map()));
  const key = `${path.connId ?? ""}\0${canonicalJson(path.storageOptions)}`;
  let fs = perBackend.get(key);
  if (fs === undefined) {
    fs = backend.getFs(path.connId, path.storageOptions, STORAGE_ENV);
    perBackend.set(key, fs);
    const cache = perBackend;
    fs.catch(() => cache.delete(key));
  }
  return fs;
}

let storagePackageLoader: () => Promise<unknown> = () => import("@apache-airflow/ts-sdk-storage");
let storagePackageLoad: Promise<void> | undefined;
let storagePackageFound = false;

/**
 * Import the storage package once and register what it serves for the schemes nothing else serves.
 * A package that is not installed is remembered, so a path on an unserved scheme fails fast.
 */
function loadStoragePackage(): Promise<void> {
  storagePackageLoad ??= (async () => {
    let loaded: unknown;
    try {
      loaded = await storagePackageLoader();
    } catch (error) {
      if (isMissingStoragePackage(error)) return;
      storagePackageLoad = undefined;
      throw error;
    }
    const backends = isPlainRecord(loaded) ? loaded["backends"] : undefined;
    if (!Array.isArray(backends)) {
      throw new StorageError(`${STORAGE_PACKAGE} does not export "backends"`, "InvalidConfig");
    }
    storagePackageFound = true;
    for (const backend of backends as StorageBackend[]) {
      for (const scheme of backend.schemes) {
        if (!registered.has(scheme.toLowerCase())) registered.set(scheme.toLowerCase(), backend);
      }
    }
  })();
  return storagePackageLoad;
}

function isMissingStoragePackage(error: unknown): boolean {
  return (
    error instanceof Error &&
    (error as { code?: unknown }).code === "ERR_MODULE_NOT_FOUND" &&
    error.message.includes(`'${STORAGE_PACKAGE}'`)
  );
}

/** Internal: swap the storage package import, or restore it with `undefined`. For tests. */
export function setStoragePackageLoader(loader: (() => Promise<unknown>) | undefined): void {
  storagePackageLoader = loader ?? (() => import("@apache-airflow/ts-sdk-storage"));
  storagePackageLoad = undefined;
  storagePackageFound = false;
}

/** Internal: forget every registered backend, file system and package load. For tests. */
export function resetStorage(): void {
  registered.clear();
  fileSystems = new WeakMap();
  storagePackageLoad = undefined;
  storagePackageFound = false;
}

function canonicalJson(value: unknown): string {
  return JSON.stringify(value, (_key, item: unknown) =>
    isPlainRecord(item)
      ? Object.fromEntries(Object.entries(item).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)))
      : item,
  );
}
