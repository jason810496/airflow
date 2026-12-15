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

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";
import { parse } from "yaml";

import { loadProviderRegistry } from "../../../src/provider/registry.js";
import "../src/index.js";

interface Capability {
  supported: boolean;
  since?: string;
  sdk_version?: string;
}

const readJson = (path: string) =>
  JSON.parse(readFileSync(fileURLToPath(new URL(path, import.meta.url)), "utf8")) as {
    bin: Record<string, string>;
  };

const manifest = parse(
  readFileSync(fileURLToPath(new URL("../../../capabilities.yaml", import.meta.url)), "utf8"),
) as { capabilities: Record<string, Record<string, Capability>> };

describe("the provider-operators capability", () => {
  it("is supported in both authoring modes since 3.5.0", () => {
    const entry = manifest.capabilities["provider-operators"];

    expect(entry?.["dag-definition"]).toMatchObject({ supported: true, since: "3.5.0" });
    expect(entry?.["stub-task-handler"]).toMatchObject({ supported: true, since: "3.5.0" });
  });

  it("rests on a provider that registers operators and a runner that the SDK ships", async () => {
    const registry = await loadProviderRegistry([]);
    const provider = registry.list().find(({ provider }) => provider === "ts.amazon");

    expect(Object.keys(provider?.operators ?? {}).length).toBeGreaterThan(0);
    expect(readJson("../../../package.json").bin).toHaveProperty("airflow-ts-provider-runner");
  });
});
