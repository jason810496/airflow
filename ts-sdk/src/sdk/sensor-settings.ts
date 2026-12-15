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

import type { JsonValue } from "./client-types.js";
import type { TaskOptions } from "./dag.js";
import { getNumberEnv } from "./env.js";

/**
 * What a poke returns. `true` or `{ done: true }` ends the sensor, and `value` becomes its
 * `return_value` XCom. `false` or `{ done: false }` pokes again.
 */
export type PokeResult<TValue = unknown> =
  boolean | { readonly done: boolean; readonly value?: TValue };

/** Python's sensor arguments, camel-cased. Durations are seconds. */
export interface SensorSettings {
  /** Seconds between pokes. Defaults to 60. */
  readonly pokeInterval?: number;
  /**
   * Seconds from the first poke until the sensor fails. In `reschedule` mode the time between
   * reschedules counts. Defaults to `[sensors] default_timeout`, which is 604800 (7 days).
   */
  readonly timeout?: number;
  /**
   * `poke` keeps a worker slot and sleeps between pokes. `reschedule` frees the slot after each
   * poke that is not done and runs the task again later. Defaults to `poke`.
   */
  readonly mode?: "poke" | "reschedule";
  /** Wait longer between pokes each time. */
  readonly exponentialBackoff?: boolean;
  /** The longest wait between pokes with `exponentialBackoff`, in seconds. `0` sets no limit. */
  readonly maxWait?: number;
  /** Skip the task, in place of failing it, when the sensor times out. */
  readonly softFail?: boolean;
  /** Skip the task when a poke throws. It cannot be set with `softFail`. */
  readonly neverFail?: boolean;
  /** Log an error a poke throws and poke again, in place of failing the task. */
  readonly silentFail?: boolean;
}

/** The options of a sensor task: the task options and the sensor settings. */
export type SensorOptions = TaskOptions & SensorSettings;

/** A function that pokes. It takes the same arguments as a task function. */
export type PokeFunction<TArgs, TValue> = (
  args: TArgs,
) => PokeResult<TValue> | Promise<PokeResult<TValue>>;

/** Internal: the settings of a sensor with every default applied. */
export interface ResolvedSensorSettings {
  readonly pokeInterval: number;
  readonly timeout: number;
  readonly mode: "poke" | "reschedule";
  readonly exponentialBackoff: boolean;
  readonly maxWait: number | undefined;
  readonly softFail: boolean;
  readonly neverFail: boolean;
  readonly silentFail: boolean;
}

/** Internal: the keys of {@link SensorSettings}, which split a sensor's options from a task's. */
export const SENSOR_SETTING_KEYS: ReadonlySet<string> = new Set([
  "pokeInterval",
  "timeout",
  "mode",
  "exponentialBackoff",
  "maxWait",
  "softFail",
  "neverFail",
  "silentFail",
]);

const DEFAULT_POKE_INTERVAL = 60;
// `[sensors] default_timeout`, as Airflow's config reference gives it.
const DEFAULT_TIMEOUT = 604800;
const DEFAULT_TIMEOUT_ENV = "AIRFLOW__SENSORS__DEFAULT_TIMEOUT";

function numberSetting(label: string, key: string, value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) {
    throw new Error(
      `${label}: ${key} must be a non-negative number of seconds, got ${JSON.stringify(value)}`,
    );
  }
  return value;
}

function booleanSetting(label: string, key: string, value: unknown): boolean | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "boolean") {
    throw new Error(`${label}: ${key} must be true or false, got ${JSON.stringify(value)}`);
  }
  return value;
}

/**
 * Internal: the settings of a sensor. A later layer beats an earlier one, and a key a layer sets to
 * `undefined` leaves the earlier value. `label` names the task in an error, as in `Dag "d" task "t"`.
 *
 * It applies Python's checks: a number must not be negative, `mode` is `poke` or `reschedule`, and
 * `softFail` and `neverFail` exclude each other.
 */
export function resolveSensorSettings(
  label: string,
  ...layers: readonly (SensorSettings | undefined)[]
): ResolvedSensorSettings {
  const merged: Record<string, unknown> = {};
  for (const layer of layers) {
    if (layer === undefined) continue;
    for (const [key, value] of Object.entries(layer)) {
      if (!SENSOR_SETTING_KEYS.has(key)) {
        throw new Error(`${label}: unknown sensor setting "${key}"`);
      }
      if (value !== undefined) merged[key] = value;
    }
  }
  const mode = merged["mode"] ?? "poke";
  if (mode !== "poke" && mode !== "reschedule") {
    throw new Error(`${label}: mode must be "poke" or "reschedule", got ${JSON.stringify(mode)}`);
  }
  const softFail = booleanSetting(label, "softFail", merged["softFail"]) ?? false;
  const neverFail = booleanSetting(label, "neverFail", merged["neverFail"]) ?? false;
  if (softFail && neverFail) {
    throw new Error(`${label}: softFail and neverFail are mutually exclusive, set only one`);
  }
  return Object.freeze({
    pokeInterval:
      numberSetting(label, "pokeInterval", merged["pokeInterval"]) ?? DEFAULT_POKE_INTERVAL,
    timeout:
      numberSetting(label, "timeout", merged["timeout"]) ??
      getNumberEnv(DEFAULT_TIMEOUT_ENV, DEFAULT_TIMEOUT),
    mode,
    exponentialBackoff:
      booleanSetting(label, "exponentialBackoff", merged["exponentialBackoff"]) ?? false,
    maxWait: numberSetting(label, "maxWait", merged["maxWait"]),
    softFail,
    neverFail,
    silentFail: booleanSetting(label, "silentFail", merged["silentFail"]) ?? false,
  });
}

/** Internal: an options object split into the settings of a sensor and the options of its task. */
export interface SplitSensorOptions {
  readonly settings: SensorSettings;
  readonly taskOptions: Record<PropertyKey, unknown>;
}

/** Internal: split `options` by key, into the sensor settings and everything else. */
export function splitSensorOptions(options: Readonly<Record<string, unknown>>): SplitSensorOptions {
  const settings: Record<string, unknown> = {};
  const taskOptions: Record<PropertyKey, unknown> = {};
  for (const key of Reflect.ownKeys(options)) {
    const value = (options as Record<PropertyKey, unknown>)[key];
    if (typeof key === "string" && SENSOR_SETTING_KEYS.has(key)) settings[key] = value;
    else taskOptions[key] = value;
  }
  return { settings: settings as SensorSettings, taskOptions };
}

/**
 * Internal: the keys a sensor adds to its serialized task, under Python's names and in seconds.
 * `reschedule` is the flag Python writes beside `mode`. A setting at its default `false` is left
 * out, as is a `maxWait` that is not set.
 */
export function serializeSensorSettings(
  settings: ResolvedSensorSettings,
): Record<string, JsonValue> {
  return {
    reschedule: settings.mode === "reschedule",
    mode: settings.mode,
    poke_interval: settings.pokeInterval,
    timeout: settings.timeout,
    ...(settings.exponentialBackoff && { exponential_backoff: true }),
    ...(settings.maxWait !== undefined && { max_wait: settings.maxWait }),
    ...(settings.softFail && { soft_fail: true }),
    ...(settings.neverFail && { never_fail: true }),
    ...(settings.silentFail && { silent_fail: true }),
  };
}
