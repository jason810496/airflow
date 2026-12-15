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

import { StorageError, StorageNotFoundError } from "@apache-airflow/ts-sdk";
import type {
  ConnectionResult,
  FileSystem,
  StorageBackend,
  StorageEnv,
} from "@apache-airflow/ts-sdk";
import { expect } from "vitest";

import { openDalBackend, type OpenDalService } from "../src/backend.js";
import { ServiceConfigError } from "../src/connection.js";

/** A connection whose extra is `extra` (an object, which is written as JSON, or raw text). */
export function connection(
  type: string,
  extra: Record<string, unknown> | string | null,
  fields: Partial<ConnectionResult> = {},
): ConnectionResult {
  return {
    id: `${type}_test`,
    type,
    extra: typeof extra === "string" || extra === null ? extra : JSON.stringify(extra),
    ...fields,
  };
}

/** The message of the {@link ServiceConfigError} that `build` throws. */
export function refusal(build: () => unknown): string {
  try {
    build();
  } catch (error) {
    expect(error).toBeInstanceOf(ServiceConfigError);
    return (error as Error).message;
  }
  throw new Error("expected the configuration to be refused");
}

/** An environment that serves `connections` by id. */
export function envWith(connections: Record<string, ConnectionResult> = {}): StorageEnv {
  return {
    getConnection: async (connId) => {
      const conn = connections[connId];
      if (conn === undefined) throw new Error(`No connection "${connId}"`);
      return conn;
    },
    errors: { NotFound: StorageNotFoundError, Storage: StorageError },
  };
}

/** OpenDAL's in-memory service with real directories and one store per container. */
export const containers: OpenDalService = {
  schemes: ["mem"],
  service: "memory",
  connTypes: [],
  directories: true,
  config: () => ({}),
};

/** The same store as an object store: a directory exists only while something is below it. */
export const flat: OpenDalService = { ...containers, schemes: ["flat"], directories: false };

/** OpenDAL's local file service rooted at `root`. It can copy and rename natively. */
export function localFiles(root: string): OpenDalService {
  return {
    schemes: ["local"],
    service: "fs",
    connTypes: [],
    containerless: true,
    directories: true,
    config: () => ({ root }),
  };
}

export function fsFor(
  service: OpenDalService,
  env: StorageEnv = envWith(),
  backend: StorageBackend = openDalBackend(service),
): Promise<FileSystem> {
  return backend.getFs(null, {}, env);
}

export async function writeBytes(fs: FileSystem, path: string, data: Uint8Array): Promise<void> {
  const writer = (await fs.openWrite(path)).getWriter();
  await writer.write(data);
  await writer.close();
}

export async function readBytes(fs: FileSystem, path: string): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  const reader = (await fs.openRead(path)).getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
  }
  return Buffer.concat(chunks);
}

export const text = (value: string): Uint8Array => new TextEncoder().encode(value);

export async function names(fs: FileSystem, path: string): Promise<string[]> {
  const found: string[] = [];
  for await (const entry of fs.list(path)) found.push(entry.path);
  return found.sort();
}
