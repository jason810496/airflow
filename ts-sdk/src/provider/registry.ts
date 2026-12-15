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

// The provider registry, which plays the role of Python's `ProvidersManager`. A provider package
// calls `registerProvider()` from its entry module, with lazy entries for what it provides. A
// provider linked into a Dag's bundle registers when the bundle imports it. A provider in a
// coordinator's `node_modules` registers when `loadProviderRegistry()` imports its entry.
//
// Registrations live in one global store, as the serve latch does, so a provider that resolves its
// own copy of the SDK still fills the registry the runtime reads.
//
// The runtime imports every entry at start-up, so an entry module stays small and imports a
// provider's code only inside its lazy entries. A provider must not set `"sideEffects": false`
// in its `package.json`, or a bundler can drop its `registerProvider()` call.

import type { Dirent } from "node:fs";
import { readdir, readFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

import { isPlainRecord } from "../sdk/dag.js";
import { errorMessage } from "../sdk/error-message.js";
import type { OperatorTask } from "../sdk/operator-task.js";
import type { StorageBackend } from "../sdk/storage.js";
import type { HookClass } from "./hook.js";

/**
 * An operator of a provider, whatever its arguments. A registry cannot know them, so a caller that
 * builds the task casts its arguments, which it has decoded at run time.
 */
export type AnyProviderOperator = (args: never) => OperatorTask;

/** What a provider registers when its entry module is imported. Each value loads its module on first use. */
export interface ProviderInfo {
  /** The provider ID, such as `"ts.amazon"`. */
  readonly provider: string;
  /** The Python wrapper distribution, when the provider has one. */
  readonly pythonPackage?: string;
  /** Keyed by the Python class path of the operator. */
  readonly operators?: Readonly<Record<string, () => Promise<AnyProviderOperator>>>;
  /** Keyed by `conn_type`. */
  readonly hooks?: Readonly<Record<string, () => Promise<HookClass>>>;
  /** Keyed by URL scheme. */
  readonly storage?: Readonly<Record<string, () => Promise<StorageBackend>>>;
}

/** Internal to the runtime; the role of Python's `ProvidersManager`. */
export interface ProviderRegistry {
  /** Every registered provider. Loads no provider module. */
  list(): readonly ProviderInfo[];
  /** Each lookup loads the module on first use, and throws an error naming the package when nothing matches. */
  operator(classpath: string): Promise<AnyProviderOperator>;
  hook(connType: string): Promise<HookClass>;
  storageBackend(scheme: string): Promise<StorageBackend>;
}

/**
 * Register what a provider offers. Call it from the provider's entry module, which the provider
 * runner imports to find the package.
 *
 * Registering an ID again replaces the earlier registration and logs a warning. Two providers that
 * register one operator class path is an error. For a hook or a storage scheme that two providers
 * register, the later one is used, and a warning says so.
 */
export function registerProvider(info: ProviderInfo): void {
  validate(info);
  const providers = store().providers;
  const others = [...providers.values()].filter((other) => other.provider !== info.provider);
  for (const classpath of Object.keys(info.operators ?? {})) {
    const owner = others.find((other) => has(other.operators, classpath));
    if (owner !== undefined) {
      throw new Error(
        `Provider "${info.provider}" registers operator "${classpath}", ` +
          `which provider "${owner.provider}" already registers`,
      );
    }
  }
  for (const kind of ["hooks", "storage"] as const) {
    for (const key of Object.keys(info[kind] ?? {})) {
      const owner = others.find((other) => has(other[kind], key));
      if (owner !== undefined) {
        console.warn(
          `Provider "${info.provider}" and provider "${owner.provider}" both register ` +
            `${KIND_LABEL[kind]} "${key}"; using the one from "${info.provider}"`,
        );
      }
    }
  }
  if (providers.delete(info.provider)) {
    console.warn(`Provider "${info.provider}" was registered again; using the latest registration`);
  }
  providers.set(info.provider, info);
}

/**
 * Import the entry of every package in `nodeModules` whose `package.json` has an `airflow` field,
 * and return the registry. A package that fails to import is logged by name and does not stop the
 * others. A lookup that matches nothing names it, because the package may have registered what
 * the lookup wanted.
 */
export async function loadProviderRegistry(
  nodeModules: readonly string[],
): Promise<ProviderRegistry> {
  const searched: SearchedDirectory[] = [];
  const failed = new Map<string, string>();
  for (const directory of nodeModules) {
    const packages = await findProviderPackages(directory);
    searched.push({ directory, packages: packages.map((found) => found.name) });
    for (const found of packages) {
      try {
        await import(pathToFileURL(found.entry).href);
      } catch (err) {
        const reason = errorMessage(err);
        failed.set(found.name, reason);
        console.warn(`Provider package "${found.name}" failed to load: ${reason}`);
      }
    }
  }
  return {
    list: () => [...store().providers.values()],
    operator: (classpath) => lookup("operators", classpath, searched, failed),
    hook: (connType) => lookup("hooks", connType, searched, failed),
    storageBackend: (scheme) => lookup("storage", scheme, searched, failed),
  };
}

type Kind = "operators" | "hooks" | "storage";

const KIND_LABEL: Readonly<Record<Kind, string>> = {
  operators: "operator",
  hooks: "hook",
  storage: "storage backend",
};

type Loaded<K extends Kind> = ReturnType<NonNullable<ProviderInfo[K]>[string]>;

interface SearchedDirectory {
  readonly directory: string;
  readonly packages: readonly string[];
}

interface Store {
  readonly providers: Map<string, ProviderInfo>;
}

const STORE = Symbol.for("airflow.ts-sdk.provider-registry");

function store(): Store {
  const holder = globalThis as unknown as Record<symbol, Store | undefined>;
  return (holder[STORE] ??= { providers: new Map() });
}

function has(entries: object | undefined, key: string): boolean {
  return entries !== undefined && Object.hasOwn(entries, key);
}

function validate(info: ProviderInfo): void {
  if (typeof info.provider !== "string" || info.provider === "") {
    throw new Error('registerProvider(...) needs a non-empty provider ID, such as "ts.amazon"');
  }
  for (const kind of ["operators", "hooks", "storage"] as const) {
    for (const [key, load] of Object.entries(info[kind] ?? {})) {
      if (typeof load !== "function") {
        throw new Error(
          `Provider "${info.provider}" registers ${KIND_LABEL[kind]} "${key}" without a function ` +
            'that loads it, such as async () => (await import("./module.js")).Value',
        );
      }
    }
  }
}

// A loader runs once, even when two tasks ask at the same time. A failure is kept too: an import
// that failed once fails the same way again.
const loads = new WeakMap<() => Promise<unknown>, Promise<unknown>>();

function loadOnce<T>(load: () => Promise<T>): Promise<T> {
  let loading = loads.get(load) as Promise<T> | undefined;
  if (loading === undefined) {
    loading = Promise.resolve().then(load);
    loads.set(load, loading);
  }
  return loading;
}

async function lookup<K extends Kind>(
  kind: K,
  key: string,
  searched: readonly SearchedDirectory[],
  failed: ReadonlyMap<string, string>,
): Promise<Awaited<Loaded<K>>> {
  const providers = [...store().providers.values()].reverse();
  const owner = providers.find((provider) => has(provider[kind], key));
  const load = owner?.[kind]?.[key] as (() => Promise<Awaited<Loaded<K>>>) | undefined;
  if (owner === undefined || load === undefined) throw missing(kind, key, searched, failed);
  try {
    return await loadOnce(load);
  } catch (err) {
    throw new Error(
      `Provider "${owner.provider}" failed to load ${KIND_LABEL[kind]} "${key}": ${errorMessage(err)}`,
      { cause: err },
    );
  }
}

function missing(
  kind: Kind,
  key: string,
  searched: readonly SearchedDirectory[],
  failed: ReadonlyMap<string, string>,
): Error {
  const where = searched.map(
    ({ directory, packages }) =>
      `${directory}: ${packages.length > 0 ? packages.join(", ") : "none"}`,
  );
  const broken = [...failed].map(([name, reason]) => `package ${name} failed to load: ${reason}`);
  return new Error(
    `No provider registers ${KIND_LABEL[kind]} "${key}". ` +
      "Install the package that provides it where this task runs" +
      (where.length > 0 ? ` (provider packages in ${where.join("; ")})` : "") +
      (broken.length > 0 ? `. ${broken.join("; ")}` : ""),
  );
}

interface ProviderPackage {
  readonly name: string;
  readonly entry: string;
}

const SDK_PACKAGE = "@apache-airflow/ts-sdk";

async function findProviderPackages(nodeModules: string): Promise<ProviderPackage[]> {
  const found: ProviderPackage[] = [];
  for (const directory of await packageDirectories(nodeModules)) {
    const manifest = await readManifest(directory);
    if (manifest === undefined || manifest.airflow == null || manifest.airflow === false) continue;
    const name = typeof manifest.name === "string" ? manifest.name : directory;
    if (name === SDK_PACKAGE) continue;
    found.push({ name, entry: resolve(directory, entryOf(manifest)) });
  }
  return found.sort((a, b) => a.name.localeCompare(b.name));
}

/** Every package directory of a `node_modules`: its children, and the children of each `@scope`. */
async function packageDirectories(nodeModules: string): Promise<string[]> {
  const directories: string[] = [];
  for (const entry of await readDirectory(nodeModules)) {
    if (entry.name.startsWith(".")) continue;
    const path = join(nodeModules, entry.name);
    if (!entry.name.startsWith("@")) {
      directories.push(path);
      continue;
    }
    for (const scoped of await readDirectory(path)) {
      if (!scoped.name.startsWith(".")) directories.push(join(path, scoped.name));
    }
  }
  return directories;
}

async function readDirectory(path: string): Promise<Dirent[]> {
  try {
    return await readdir(path, { withFileTypes: true });
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ENOTDIR") return [];
    throw err;
  }
}

async function readManifest(directory: string): Promise<Record<string, unknown> | undefined> {
  let text: string;
  try {
    text = await readFile(join(directory, "package.json"), "utf8");
  } catch {
    return undefined;
  }
  try {
    const manifest: unknown = JSON.parse(text);
    return isPlainRecord(manifest) ? manifest : undefined;
  } catch {
    return undefined;
  }
}

/** The file the package's `"."` export names, else `main`, else `index.js`. */
function entryOf(manifest: Record<string, unknown>): string {
  const exported = manifest.exports;
  const root =
    isPlainRecord(exported) && Object.keys(exported).every((key) => key.startsWith("."))
      ? exported["."]
      : exported;
  const target = conditionTarget(root);
  if (target !== undefined) return target;
  return typeof manifest.main === "string" ? manifest.main : "index.js";
}

const IMPORT_CONDITIONS = ["import", "node", "default"] as const;

function conditionTarget(target: unknown): string | undefined {
  if (typeof target === "string") return target;
  if (Array.isArray(target)) {
    for (const candidate of target) {
      const found = conditionTarget(candidate);
      if (found !== undefined) return found;
    }
    return undefined;
  }
  if (!isPlainRecord(target)) return undefined;
  for (const condition of IMPORT_CONDITIONS) {
    const found = conditionTarget(target[condition]);
    if (found !== undefined) return found;
  }
  return undefined;
}
