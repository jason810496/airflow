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

import { parse } from "yaml";
import { describe, expect, it } from "vitest";

import { backends } from "../src/index.js";

interface Capability {
  supported: boolean;
  since?: string;
  sdk_version?: string;
}

const manifest = parse(
  readFileSync(fileURLToPath(new URL("../../capabilities.yaml", import.meta.url)), "utf8"),
) as { capabilities: Record<string, Capability> };

describe("the object-store capability", () => {
  it("is supported because the package serves s3", () => {
    expect(backends.flatMap((backend) => backend.schemes)).toContain("s3");
    expect(manifest.capabilities["object-store"]).toMatchObject({
      supported: true,
      since: "3.5.0",
    });
  });
});
