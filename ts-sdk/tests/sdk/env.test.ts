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

import { afterEach, describe, expect, it, vi } from "vitest";

import { getNumberEnv } from "../../src/sdk/env.js";

const NAME = "AIRFLOW__SENSORS__DEFAULT_TIMEOUT";

describe("getNumberEnv", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  it("returns the fallback when the variable is unset", () => {
    expect(getNumberEnv(NAME, 604800)).toBe(604800);
  });

  it.each([
    ["30", 30],
    [" 6.5 ", 6.5],
    ["0", 0],
    ["1e3", 1000],
  ])("reads %j as %d", (raw, expected) => {
    vi.stubEnv(NAME, raw);
    expect(getNumberEnv(NAME, 604800)).toBe(expected);
  });

  it.each(["", "  ", "soon", "-1", "NaN", "Infinity", "12s"])(
    "throws on %j, naming the variable",
    (raw) => {
      vi.stubEnv(NAME, raw);
      expect(() => getNumberEnv(NAME, 604800)).toThrow(
        `${NAME} is ${JSON.stringify(raw)}, which is not a non-negative number`,
      );
    },
  );
});
