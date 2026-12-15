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

import { describe, expect, it, vi } from "vitest";

import { openDalBackend } from "../src/backend.js";
import { s3 } from "../src/services/s3.js";
import { envWith } from "./helpers.js";

const fake = vi.hoisted(() => ({
  calls: [] as string[],
  options: [] as Record<string, string>[],
  rename: false,
}));

vi.mock("opendal", () => ({
  Operator: class {
    constructor(_scheme: string, options: Record<string, string>) {
      fake.options.push(options);
    }
    capability() {
      return { rename: fake.rename, copy: true, writeCanMulti: true };
    }
    async copy(from: string, to: string) {
      fake.calls.push(`copy ${from} ${to}`);
    }
    async rename(from: string, to: string) {
      fake.calls.push(`rename ${from} ${to}`);
    }
    async delete(path: string) {
      fake.calls.push(`delete ${path}`);
    }
  },
}));

describe("moving an object", () => {
  it("copies and then deletes when the service cannot rename, as S3 cannot", async () => {
    fake.calls.length = 0;
    fake.rename = false;
    const fs = await openDalBackend(s3).getFs(null, {}, envWith());

    await fs.move("demo/a.json", "demo/b.json");

    expect(fake.calls).toEqual(["copy a.json b.json", "delete a.json"]);
    expect(fake.options.at(-1)).toEqual({ bucket: "demo" });
  });

  it("renames when the service can", async () => {
    fake.calls.length = 0;
    fake.rename = true;
    const fs = await openDalBackend(s3).getFs(null, {}, envWith());

    await fs.move("demo/a.json", "demo/b.json");

    expect(fake.calls).toEqual(["rename a.json b.json"]);
  });
});
