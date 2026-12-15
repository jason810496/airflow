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

import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import { afterEach, beforeEach, describe, expect, expectTypeOf, it, vi } from "vitest";

import {
  BaseOperator,
  defineProviderOperator,
  registerProvider,
  type HookClass,
  type ProviderInfo,
} from "../../src/index.js";
import { loadProviderRegistry, type ProviderRegistry } from "../../src/provider/registry.js";
import { clearLoads, loadedSoFar } from "./fixtures/load-log.js";

const PACKAGES = fileURLToPath(new URL("./fixtures/packages", import.meta.url));
const ECHO = "airflow.providers.ts.fake.operators.echo.EchoOperator";
const STORE = Symbol.for("airflow.ts-sdk.provider-registry");

function resetStore(): void {
  delete (globalThis as unknown as Record<symbol, unknown>)[STORE];
}

let warn: ReturnType<typeof vi.spyOn>;

beforeEach(() => {
  // The fixture entries register when they are imported, so each test imports them afresh.
  vi.resetModules();
  resetStore();
  clearLoads();
  warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
});

afterEach(() => {
  warn.mockRestore();
  resetStore();
});

function providerIds(registry: ProviderRegistry): string[] {
  return registry.list().map((provider) => provider.provider);
}

describe("loadProviderRegistry", () => {
  it("registers the entry of each package that has an airflow field", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    expect(providerIds(registry).sort()).toEqual(["ts.fake", "ts.plain"]);
    expect(registry.list().find((provider) => provider.provider === "ts.fake")?.pythonPackage).toBe(
      "apache-airflow-providers-ts-fake",
    );
  });

  it("loads no operator, hook or storage module when it lists", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    expect(registry.list()).toHaveLength(2);
    expect(loadedSoFar()).toEqual([]);
  });

  it("does not import a package without an airflow field", async () => {
    await loadProviderRegistry([PACKAGES]);

    expect(warn.mock.calls.flat().join("\n")).not.toContain("not-a-provider");
  });

  it("loads an operator once, however many tasks ask", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    const [first, second] = await Promise.all([registry.operator(ECHO), registry.operator(ECHO)]);
    const third = await registry.operator(ECHO);

    expect(loadedSoFar()).toEqual(["echo operator"]);
    expect(second).toBe(first);
    expect(third).toBe(first);
    expect(first({ text: "hi" } as never)).toBeDefined();
  });

  it("looks up a hook by connection type and a storage backend by scheme", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    const FakeHook = await registry.hook("fake");
    const backend = await registry.storageBackend("fake");

    expect(FakeHook.connTypes).toEqual(["fake"]);
    expect(new FakeHook("fake_conn").connId).toBe("fake_conn");
    expect(backend.schemes).toEqual(["fake"]);
    expect(loadedSoFar()).toEqual(["fake hook", "fake storage"]);
  });

  it("names the package a lookup that matches nothing could come from", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    await expect(registry.operator("airflow.providers.ts.other.Missing")).rejects.toThrow(
      'No provider registers operator "airflow.providers.ts.other.Missing". ' +
        "Install the package that provides it where this task runs " +
        `(provider packages in ${PACKAGES}: @apache-airflow/providers-broken, ` +
        "@apache-airflow/providers-fake, providers-plain)",
    );
    await expect(registry.hook("mysql")).rejects.toThrow(/No provider registers hook "mysql"/);
    await expect(registry.storageBackend("s3")).rejects.toThrow(
      /No provider registers storage backend "s3"/,
    );
  });

  it("logs a package that fails to load, and the others still register", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    expect(providerIds(registry)).toContain("ts.fake");
    expect(warn).toHaveBeenCalledWith(
      'Provider package "@apache-airflow/providers-broken" failed to load: ' +
        "the entry of providers-broken failed",
    );
  });

  it("says in a failed lookup that a package did not load", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    await expect(registry.operator("airflow.providers.ts.broken.Missing")).rejects.toThrow(
      "package @apache-airflow/providers-broken failed to load: the entry of providers-broken failed",
    );
    await expect(registry.operator(ECHO)).resolves.toBeTypeOf("function");
  });

  it("wraps a lazy entry that fails with the provider and the key", async () => {
    const cause = new Error("Cannot find package 'native-addon'");
    registerProvider({
      provider: "ts.lazy",
      hooks: { lazy: () => Promise.reject(cause) },
    });
    const registry = await loadProviderRegistry([]);

    const failure = await registry.hook("lazy").then(
      () => undefined,
      (err: unknown) => err as Error,
    );

    expect(failure?.message).toBe(
      'Provider "ts.lazy" failed to load hook "lazy": Cannot find package \'native-addon\'',
    );
    expect(failure?.cause).toBe(cause);
  });

  it("reads providers registered without a node_modules directory", async () => {
    registerProvider({ provider: "ts.linked" });

    const registry = await loadProviderRegistry([]);

    expect(providerIds(registry)).toEqual(["ts.linked"]);
    await expect(registry.hook("x")).rejects.toThrow('No provider registers hook "x".');
    await expect(registry.hook("x")).rejects.not.toThrow(/provider packages in/);
  });

  it("sees a provider registered after it was built", async () => {
    const registry = await loadProviderRegistry([]);
    registerProvider({ provider: "ts.late" });

    expect(providerIds(registry)).toEqual(["ts.late"]);
  });

  it("reads several node_modules directories and skips one that is missing", async () => {
    const missing = join(PACKAGES, "does-not-exist");

    const registry = await loadProviderRegistry([missing, PACKAGES]);

    expect(providerIds(registry).sort()).toEqual(["ts.fake", "ts.plain"]);
    await expect(registry.hook("x")).rejects.toThrow(`${missing}: none; ${PACKAGES}: `);
  });

  it("shares registrations between two copies of the SDK", async () => {
    // Importing the registry again after a reset gives a second copy of the module.
    const first = await import("../../src/provider/registry.js");
    vi.resetModules();
    const second = await import("../../src/provider/registry.js");
    expect(second.registerProvider).not.toBe(first.registerProvider);

    first.registerProvider({ provider: "ts.first" });
    const registry = await second.loadProviderRegistry([PACKAGES]);

    expect(providerIds(registry).sort()).toEqual(["ts.fake", "ts.first", "ts.plain"]);
  });
});

describe("loadProviderRegistry packages", () => {
  let directory: string;

  beforeEach(async () => {
    directory = await mkdtemp(join(tmpdir(), "ts-sdk-providers-"));
  });

  afterEach(async () => {
    await rm(directory, { recursive: true, force: true });
    delete (globalThis as unknown as Record<symbol, unknown>)[Symbol.for("test.entries-run")];
  });

  async function addPackage(
    path: string,
    manifest: Record<string, unknown>,
    entry?: string,
  ): Promise<void> {
    const root = join(directory, path);
    await mkdir(root, { recursive: true });
    await writeFile(join(root, "package.json"), JSON.stringify({ type: "module", ...manifest }));
    if (entry !== undefined) {
      await writeFile(
        join(root, entry),
        `(globalThis[Symbol.for("test.entries-run")] ??= []).push(${JSON.stringify(path)});`,
      );
    }
  }

  function entriesRun(): string[] {
    const run = (globalThis as unknown as Record<symbol, string[] | undefined>)[
      Symbol.for("test.entries-run")
    ];
    return [...(run ?? [])].sort();
  }

  it("finds the entry through exports, main or index.js", async () => {
    await addPackage(
      "by-conditions",
      { airflow: {}, exports: { ".": { types: "./t.d.ts", import: "./c.mjs" } } },
      "c.mjs",
    );
    await addPackage("by-string", { airflow: {}, exports: "./s.mjs" }, "s.mjs");
    await addPackage(
      "by-sugar",
      { airflow: {}, exports: { node: "./n.mjs", default: "./d.mjs" } },
      "n.mjs",
    );
    await addPackage(
      "by-array",
      { airflow: {}, exports: { ".": [{ browser: "./b.mjs" }, "./a.mjs"] } },
      "a.mjs",
    );
    await addPackage("by-main", { airflow: {}, main: "./m.mjs" }, "m.mjs");
    await addPackage("by-index", { airflow: true }, "index.js");

    await loadProviderRegistry([directory]);

    expect(entriesRun()).toEqual([
      "by-array",
      "by-conditions",
      "by-index",
      "by-main",
      "by-string",
      "by-sugar",
    ]);
  });

  it("reads scoped packages and skips hidden directories, the SDK itself and invalid manifests", async () => {
    await addPackage("@scope/provider", { name: "@scope/provider", airflow: {} }, "index.js");
    await addPackage(".bin", { airflow: {} }, "index.js");
    await addPackage(
      "@apache-airflow/ts-sdk",
      { name: "@apache-airflow/ts-sdk", airflow: {} },
      "index.js",
    );
    await addPackage("opted-out", { airflow: false }, "index.js");
    await addPackage("no-manifest", {}, undefined);
    await mkdir(join(directory, "broken-json"));
    await writeFile(join(directory, "broken-json", "package.json"), "{ not json");
    await writeFile(join(directory, "a-file"), "not a package");

    await loadProviderRegistry([directory]);

    expect(entriesRun()).toEqual(["@scope/provider"]);
  });

  it("names a package whose entry file is missing", async () => {
    await addPackage("no-entry", { name: "no-entry", airflow: {}, main: "./gone.mjs" });

    await loadProviderRegistry([directory]);

    expect(warn.mock.calls.flat().join("\n")).toMatch(/Provider package "no-entry" failed to load/);
  });
});

describe("registerProvider", () => {
  it("accepts the operator, hook and storage entries a provider declares", () => {
    class Greet extends BaseOperator<{ name: string }, string> {
      async execute({ name }: { name: string }): Promise<string> {
        return `hello ${name}`;
      }
    }
    const GreetOperator = defineProviderOperator<{ name: string }, string>(
      {
        module: "airflow.providers.ts.typed",
        className: "GreetOperator",
        params: { name: { name: "name", required: true } },
      },
      Greet,
    );
    const info = {
      provider: "ts.typed",
      operators: { "airflow.providers.ts.typed.GreetOperator": async () => GreetOperator },
    } satisfies ProviderInfo;

    registerProvider(info);

    expectTypeOf(info).toExtend<ProviderInfo>();
    expectTypeOf<HookClass>().toBeConstructibleWith("conn");
  });

  it("replaces a provider registered under the same ID, and warns", async () => {
    registerProvider({
      provider: "ts.again",
      hooks: {
        old: async () =>
          (await import("./fixtures/packages/@apache-airflow/providers-fake/hooks.js")).FakeHook,
      },
    });
    registerProvider({ provider: "ts.again", pythonPackage: "second" });

    const registry = await loadProviderRegistry([]);

    expect(registry.list()).toEqual([{ provider: "ts.again", pythonPackage: "second" }]);
    await expect(registry.hook("old")).rejects.toThrow(/No provider registers hook "old"/);
    expect(warn).toHaveBeenCalledWith(
      'Provider "ts.again" was registered again; using the latest registration',
    );
  });

  it("rejects an operator class path another provider registers", async () => {
    const entry = async () =>
      (await import("./fixtures/packages/@apache-airflow/providers-fake/operators.js"))
        .EchoOperator;
    registerProvider({ provider: "ts.one", operators: { [ECHO]: entry } });

    expect(() => registerProvider({ provider: "ts.two", operators: { [ECHO]: entry } })).toThrow(
      `Provider "ts.two" registers operator "${ECHO}", which provider "ts.one" already registers`,
    );
    expect(providerIds(await loadProviderRegistry([]))).toEqual(["ts.one"]);
  });

  it("uses the later provider for a hook or storage scheme two providers register, and warns", async () => {
    const hook = (id: string) => async () =>
      class extends (await import("../../src/provider/hook.js")).Hook<string> {
        static override readonly connTypes = [id];
        constructor() {
          super(id);
        }
        async getConn(): Promise<string> {
          return id;
        }
      };
    registerProvider({ provider: "ts.a", hooks: { aws: hook("a") } });
    registerProvider({ provider: "ts.b", hooks: { aws: hook("b") } });

    const registry = await loadProviderRegistry([]);

    expect((await registry.hook("aws")).connTypes).toEqual(["b"]);
    expect(warn).toHaveBeenCalledWith(
      'Provider "ts.b" and provider "ts.a" both register hook "aws"; using the one from "ts.b"',
    );
  });

  it("rejects a registration with no ID or an entry that is not a function", () => {
    expect(() => registerProvider({ provider: "" })).toThrow(/needs a non-empty provider ID/);
    expect(() =>
      registerProvider({
        provider: "ts.bad",
        hooks: { aws: {} as unknown as () => Promise<HookClass> },
      }),
    ).toThrow('Provider "ts.bad" registers hook "aws" without a function that loads it');
  });
});
