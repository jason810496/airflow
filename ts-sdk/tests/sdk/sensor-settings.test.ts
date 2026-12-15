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

import {
  resolveSensorSettings,
  SENSOR_SETTING_KEYS,
  type SensorSettings,
} from "../../src/sdk/sensor-settings.js";

const LABEL = 'Dag "d" task "t"';

describe("resolveSensorSettings", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  it("applies Python's defaults", () => {
    expect(resolveSensorSettings(LABEL)).toEqual({
      pokeInterval: 60,
      timeout: 604800,
      mode: "poke",
      exponentialBackoff: false,
      maxWait: undefined,
      softFail: false,
      neverFail: false,
      silentFail: false,
    });
  });

  it("reads the default timeout from [sensors] default_timeout", () => {
    vi.stubEnv("AIRFLOW__SENSORS__DEFAULT_TIMEOUT", "30");
    expect(resolveSensorSettings(LABEL).timeout).toBe(30);
    expect(resolveSensorSettings(LABEL, { timeout: 5 }).timeout).toBe(5);
  });

  it("rejects a default timeout that is not a number", () => {
    vi.stubEnv("AIRFLOW__SENSORS__DEFAULT_TIMEOUT", "soon");
    expect(() => resolveSensorSettings(LABEL)).toThrow("AIRFLOW__SENSORS__DEFAULT_TIMEOUT");
    // A timeout the task sets does not read the variable.
    expect(resolveSensorSettings(LABEL, { timeout: 5 }).timeout).toBe(5);
  });

  it("lets a later layer beat an earlier one and skips a layer or key that is undefined", () => {
    const resolved = resolveSensorSettings(
      LABEL,
      { pokeInterval: 10, mode: "reschedule", maxWait: 7 },
      undefined,
      { pokeInterval: 20, mode: undefined },
    );
    expect(resolved).toMatchObject({ pokeInterval: 20, mode: "reschedule", maxWait: 7 });
  });

  it("returns a frozen object", () => {
    expect(Object.isFrozen(resolveSensorSettings(LABEL))).toBe(true);
  });

  it("names every setting in SENSOR_SETTING_KEYS", () => {
    const all: Required<SensorSettings> = {
      pokeInterval: 1,
      timeout: 1,
      mode: "poke",
      exponentialBackoff: true,
      maxWait: 1,
      softFail: true,
      neverFail: false,
      silentFail: true,
    };
    expect([...SENSOR_SETTING_KEYS].sort()).toEqual(Object.keys(all).sort());
    expect(resolveSensorSettings(LABEL, all)).toMatchObject(all);
  });

  it.each(["pokeInterval", "timeout", "maxWait"] as const)(
    "rejects a %s that is negative, not finite or not a number",
    (key) => {
      for (const value of [-1, Number.NaN, Number.POSITIVE_INFINITY, "5", null]) {
        expect(() => resolveSensorSettings(LABEL, { [key]: value } as SensorSettings)).toThrow(
          `${LABEL}: ${key} must be a non-negative number of seconds`,
        );
      }
    },
  );

  it.each(["pokeInterval", "timeout", "maxWait"] as const)("accepts a %s of 0", (key) => {
    expect(resolveSensorSettings(LABEL, { [key]: 0 })[key]).toBe(0);
  });

  it("rejects a mode that is not poke or reschedule", () => {
    expect(() => resolveSensorSettings(LABEL, { mode: "defer" as "poke" })).toThrow(
      `${LABEL}: mode must be "poke" or "reschedule", got "defer"`,
    );
  });

  it.each(["exponentialBackoff", "softFail", "neverFail", "silentFail"] as const)(
    "rejects a %s that is not a boolean",
    (key) => {
      expect(() =>
        resolveSensorSettings(LABEL, { [key]: "yes" } as unknown as SensorSettings),
      ).toThrow(`${LABEL}: ${key} must be true or false, got "yes"`);
    },
  );

  it("rejects softFail and neverFail together, even from two layers", () => {
    const expected = `${LABEL}: softFail and neverFail are mutually exclusive`;
    expect(() => resolveSensorSettings(LABEL, { softFail: true, neverFail: true })).toThrow(
      expected,
    );
    expect(() => resolveSensorSettings(LABEL, { neverFail: true }, { softFail: true })).toThrow(
      expected,
    );
    expect(resolveSensorSettings(LABEL, { softFail: true, neverFail: false }).softFail).toBe(true);
  });

  it("rejects an unknown setting, naming it", () => {
    expect(() =>
      resolveSensorSettings(LABEL, { poke_interval: 5 } as unknown as SensorSettings),
    ).toThrow(`${LABEL}: unknown sensor setting "poke_interval"`);
  });
});
