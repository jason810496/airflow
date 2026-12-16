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

import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import {
  buildFeatures,
  listFeatures,
  packArgs,
  selectFeatures,
} from "../../example/scripts/build-features.mjs";

const EXAMPLE_DIR = fileURLToPath(new URL("../../example", import.meta.url));

let exampleDir: string;

beforeEach(() => {
  exampleDir = mkdtempSync(join(tmpdir(), "build-features-"));
});

afterEach(() => {
  rmSync(exampleDir, { recursive: true, force: true });
});

function addFeature(name: string): void {
  mkdirSync(join(exampleDir, "src", "features"), { recursive: true });
  writeFileSync(join(exampleDir, "src", "features", name), "");
}

/** A stand-in for `airflow-ts-pack` that appends its arguments to `packed.jsonl`. */
function installFakePack(exitCode = 0): string {
  const bin = join(exampleDir, "node_modules", ".bin");
  mkdirSync(bin, { recursive: true });
  const log = join(exampleDir, "packed.jsonl");
  const script = [
    "#!/usr/bin/env node",
    'const { appendFileSync } = require("node:fs");',
    `appendFileSync(${JSON.stringify(log)}, JSON.stringify({ args: process.argv.slice(2), cwd: process.cwd() }) + "\\n");`,
    `process.exit(${exitCode});`,
  ].join("\n");
  writeFileSync(join(bin, "airflow-ts-pack"), script);
  chmodSync(join(bin, "airflow-ts-pack"), 0o755);
  return log;
}

function readPacked(log: string): { args: string[]; cwd: string }[] {
  return readFileSync(log, "utf8")
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
}

describe("listFeatures", () => {
  it("returns nothing when the features directory does not exist", () => {
    expect(listFeatures(join(exampleDir, "src", "features"))).toEqual([]);
  });

  it("lists the entrypoints sorted, without their extension", () => {
    addFeature("task-loop.ts");
    addFeature("assets.ts");

    expect(listFeatures(join(exampleDir, "src", "features"))).toEqual(["assets", "task-loop"]);
  });

  it("skips scratch files, hidden files, declarations, other extensions and directories", () => {
    addFeature("_scratch-assets.ts");
    addFeature(".hidden.ts");
    addFeature("types.d.ts");
    addFeature("notes.md");
    addFeature("helper.mjs");
    mkdirSync(join(exampleDir, "src", "features", "node_modules"));
    mkdirSync(join(exampleDir, "src", "features", "nested.ts"));
    addFeature("callbacks.ts");

    expect(listFeatures(join(exampleDir, "src", "features"))).toEqual(["callbacks"]);
  });
});

describe("packArgs", () => {
  it("packs one feature into a .min.mjs bundle of the same name", () => {
    expect(packArgs("object-storage")).toEqual([
      "src/features/object-storage.ts",
      "--outfile",
      "dist/object-storage.min.mjs",
    ]);
  });
});

describe("selectFeatures", () => {
  const available = ["assets", "callbacks", "task-loop"];

  it("selects everything when nothing is requested", () => {
    expect(selectFeatures(available, [])).toEqual(available);
  });

  it("selects only the requested features, in the order given", () => {
    expect(selectFeatures(available, ["task-loop", "assets"])).toEqual(["task-loop", "assets"]);
  });

  it("names the unknown feature and the available ones", () => {
    expect(() => selectFeatures(available, ["assets", "nope"])).toThrow(
      "Unknown feature nope; src/features has: assets, callbacks, task-loop",
    );
  });

  it("says when there are no features to choose from", () => {
    expect(() => selectFeatures([], ["assets"])).toThrow("src/features has: none");
  });
});

describe("buildFeatures", () => {
  it("runs airflow-ts-pack once per feature from the example directory", () => {
    const log = installFakePack();
    addFeature("assets.ts");
    addFeature("callbacks.ts");

    expect(buildFeatures(exampleDir)).toEqual(["assets", "callbacks"]);

    const runs = readPacked(log);
    expect(runs.map((run) => run.args)).toEqual([
      ["src/features/assets.ts", "--outfile", "dist/assets.min.mjs"],
      ["src/features/callbacks.ts", "--outfile", "dist/callbacks.min.mjs"],
    ]);
    expect(new Set(runs.map((run) => run.cwd)).size).toBe(1);
  });

  it("packs only the requested feature", () => {
    const log = installFakePack();
    addFeature("assets.ts");
    addFeature("callbacks.ts");

    buildFeatures(exampleDir, ["callbacks"]);

    expect(readPacked(log).map((run) => run.args[0])).toEqual(["src/features/callbacks.ts"]);
  });

  it("packs nothing when no feature exists", () => {
    const log = installFakePack();

    expect(buildFeatures(exampleDir)).toEqual([]);
    expect(() => readFileSync(log)).toThrow();
  });

  it("stops at the first feature that fails to pack and names it", () => {
    const log = installFakePack(1);
    addFeature("assets.ts");
    addFeature("callbacks.ts");

    expect(() => buildFeatures(exampleDir)).toThrow("Packing assets failed");
    expect(readPacked(log)).toHaveLength(1);
  });
});

describe("the example's feature entrypoints", () => {
  it("each serves a bundle, so the packed file registers Dags", () => {
    const featuresDir = join(EXAMPLE_DIR, "src", "features");
    for (const name of listFeatures(featuresDir)) {
      expect(readFileSync(join(featuresDir, `${name}.ts`), "utf8"), name).toMatch(/\.serve\(\)/);
    }
  });
});
