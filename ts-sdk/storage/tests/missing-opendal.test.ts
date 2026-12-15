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

import { describe, expect, it, vi } from "vitest";

import { OPENDAL_VERSION, openDalBackend } from "../src/backend.js";
import { memory } from "../src/services/memory.js";
import { envWith } from "./helpers.js";

vi.mock("opendal", () => {
  throw new Error("Cannot find package 'opendal'");
});

describe("a bundle without opendal installed next to it", () => {
  it("fails with the install command", async () => {
    const failure = openDalBackend(memory).getFs(null, {}, envWith());
    await expect(failure).rejects.toMatchObject({ code: "InvalidConfig" });
    await expect(failure).rejects.toThrow(
      `npm install opendal@${OPENDAL_VERSION} --prefix <bundle dir>`,
    );
  });

  it("names the version that package.json pins", () => {
    const manifest = JSON.parse(
      readFileSync(new URL("../package.json", import.meta.url), "utf-8"),
    ) as { dependencies: Record<string, string> };
    expect(manifest.dependencies["opendal"]).toBe(OPENDAL_VERSION);
  });
});
