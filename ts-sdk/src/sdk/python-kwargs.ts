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

// The arguments of a Python reference, such as a timetable or a trigger class that a plugin
// registers. A bundle has no Python objects, so a reference takes only the values that have a
// Python counterpart, and writes them in the tags Python's `BaseSerialization` uses. Airflow
// decodes them when it parses the Dag and constructs the class.

import { hasAssetBrand, readAssetExpression, type AssetExpression } from "./assets.js";
import { brand, DUPLICATE_COPY_HINT, hasBrand } from "./brand.js";
import type { JsonObject, JsonValue } from "./client-types.js";
import { isPlainRecord } from "./dag.js";
import { describeType } from "./plain-json.js";

/** The parts of a duration, which add up. Each is a finite number and may be negative. */
export interface TimedeltaParts {
  readonly days?: number;
  readonly hours?: number;
  readonly minutes?: number;
  readonly seconds?: number;
  readonly milliseconds?: number;
}

/**
 * Python's `timedelta`, for the arguments of a Python reference. Make one with {@link timedelta}.
 * A plain number stays a number in a reference, so a duration needs this type.
 */
export class Timedelta {
  /** The whole duration in seconds, to the microsecond as Python keeps it. */
  readonly totalSeconds: number;

  /** @internal Made by `timedelta()`. */
  constructor(totalSeconds: number) {
    brand(this, "Timedelta");
    this.totalSeconds = totalSeconds;
    Object.freeze(this);
  }
}

/** A value a Python reference can take as an argument. Python gets its counterpart. */
export type PythonValue =
  | null
  | boolean
  | number
  | string
  | Date
  | Timedelta
  | AssetExpression
  | readonly PythonValue[]
  | { readonly [key: string]: PythonValue };

/** The keyword arguments of a Python class constructor. */
export type PythonKwargs = { readonly [name: string]: PythonValue };

const PART_SECONDS: Readonly<Record<keyof TimedeltaParts, number>> = {
  days: 86_400,
  hours: 3_600,
  minutes: 60,
  seconds: 1,
  milliseconds: 0.001,
};

// Python's timedelta keeps whole microseconds. A double holds them exactly up to this many seconds.
const MICROSECOND_LIMIT = Number.MAX_SAFE_INTEGER / 1e6;

// Python's timedelta holds at most 999999999 days.
const MAX_SECONDS = 86_400_000_000_000;

// Python's datetime holds the years 1 to 9999.
const MIN_EPOCH_MS = -62_135_596_800_000;
const MAX_EPOCH_MS = 253_402_300_799_999;

/** Internal: whether `epochMs` is an instant Python's `datetime` can hold. */
export function isPythonDatetimeInstant(epochMs: number): boolean {
  return epochMs >= MIN_EPOCH_MS && epochMs <= MAX_EPOCH_MS;
}

// An ISO 8601 date and time with an offset: a `Z` or `+hh:mm`. `Date.parse` reads one without as
// local time, which Python's `datetime` would hold as naive.
const OFFSET_DATE_TIME =
  /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,6}))?)?(Z|[+-]\d{2}:\d{2})$/;

/**
 * Internal: the instant, in epoch milliseconds, of an ISO 8601 date and time with an offset, or
 * `undefined` when `text` is not one, names a date that does not exist, or is out of Python's range.
 */
export function parseOffsetDateTime(text: string): number | undefined {
  const parts = OFFSET_DATE_TIME.exec(text);
  if (parts === null) return undefined;
  const [, year, month, day, hour, minute, second = "00", fraction = "", offset] = parts;
  const local = `${year}-${month}-${day}T${hour}:${minute}:${second}`;
  const millis = fraction.padEnd(3, "0").slice(0, 3);
  const utc = Date.parse(`${local}.${millis}Z`);
  // A date that does not exist, such as February 30, rolls over in `Date`, so compare it back.
  if (Number.isNaN(utc) || new Date(utc).toISOString().slice(0, 19) !== local) return undefined;
  let offsetMs = 0;
  if (offset !== "Z") {
    const hours = Number(offset!.slice(1, 3));
    const minutes = Number(offset!.slice(4, 6));
    if (hours > 23 || minutes > 59) return undefined;
    offsetMs = (offset!.startsWith("-") ? -1 : 1) * (hours * 60 + minutes) * 60_000;
  }
  const instant = utc - offsetMs;
  return isPythonDatetimeInstant(instant) ? instant : undefined;
}

/** A duration, as Python's `timedelta(days=..., hours=..., ...)` makes one. */
export function timedelta(parts: TimedeltaParts): Timedelta {
  if (!isPlainRecord(parts)) {
    throw new Error(`timedelta() takes an object of parts, not ${describeType(parts)}`);
  }
  let total = 0;
  for (const key of Reflect.ownKeys(parts)) {
    if (typeof key !== "string" || !Object.hasOwn(PART_SECONDS, key)) {
      throw new Error(`Unknown part "${String(key)}" for timedelta()`);
    }
    const amount: unknown = parts[key as keyof TimedeltaParts];
    if (typeof amount !== "number" || !Number.isFinite(amount)) {
      throw new Error(`timedelta() ${key} must be a finite number, not ${describeType(amount)}`);
    }
    total += amount * PART_SECONDS[key as keyof TimedeltaParts];
  }
  const rounded = Math.abs(total) < MICROSECOND_LIMIT ? Math.round(total * 1e6) / 1e6 : total;
  if (Math.abs(rounded) >= MAX_SECONDS) {
    throw new Error("timedelta() is longer than the 999999999 days Python can hold");
  }
  return new Timedelta(rounded);
}

/**
 * Internal: `path` as the import path of a Python class, such as `my_plugin.timetables.Workday`.
 * `label` names the reference in an error. `what` and `example` reword the error for a path that
 * names something other than a class.
 */
export function checkImportPath(
  label: string,
  path: unknown,
  what = "a Python class",
  example = "my_plugin.timetables.Workday",
): string {
  if (typeof path === "string" && /^[^\s.]+(\.[^\s.]+)+$/.test(path)) return path;
  const given = typeof path === "string" ? JSON.stringify(path) : describeType(path);
  throw new Error(`${label} needs the import path of ${what}, such as "${example}", not ${given}`);
}

/**
 * Internal: the arguments of a Python reference as they are sent: each value as Python's
 * `BaseSerialization` writes it, and the map of arguments itself as it is. `label` names the
 * reference in an error.
 */
export function encodePythonKwargs(kwargs: unknown, label: string): { [name: string]: JsonValue } {
  if (kwargs === undefined) return {};
  if (!isPlainRecord(kwargs)) {
    throw new Error(`${label} arguments must be an object, not ${describeType(kwargs)}`);
  }
  return encodeEntries(kwargs, label, "", new Set([kwargs]));
}

function encodeEntries(
  record: Readonly<Record<string, unknown>>,
  label: string,
  path: string,
  ancestors: Set<object>,
): { [name: string]: JsonValue } {
  return Object.fromEntries(
    Object.entries(record).map(([key, item]) => [
      key,
      encodeValue(item, label, path === "" ? key : `${path}.${key}`, ancestors),
    ]),
  );
}

function encodeValue(
  value: unknown,
  label: string,
  path: string,
  ancestors: Set<object>,
): JsonValue {
  switch (typeof value) {
    case "string":
    case "boolean":
      return value;
    case "number":
      if (Number.isFinite(value)) return value;
      throw unsupported(value, label, path);
    case "object":
      break;
    default:
      throw unsupported(value, label, path);
  }
  if (value === null) return null;
  if (value instanceof Date) return encodeDate(value, label, path);
  if (value instanceof Timedelta) return { __type: "timedelta", __var: value.totalSeconds };
  if (hasAssetBrand(value)) return encodeAsset(value, label, path);
  if (hasBrand(value, "Timedelta")) {
    throw new Error(`${label} argument ${path} ${DUPLICATE_COPY_HINT}`);
  }
  if (!Array.isArray(value) && !isPlainRecord(value)) throw unsupported(value, label, path);
  if (ancestors.has(value)) {
    throw new Error(`${label} argument ${path} refers back to itself, so it cannot be sent`);
  }
  ancestors.add(value);
  try {
    if (Array.isArray(value)) {
      // A loop, not map(), so a hole in a sparse array is rejected as undefined.
      const items: JsonValue[] = [];
      for (let index = 0; index < value.length; index += 1) {
        items.push(encodeValue(value[index], label, `${path}[${index}]`, ancestors));
      }
      return items;
    }
    return { __type: "dict", __var: encodeEntries(value, label, path, ancestors) };
  } finally {
    ancestors.delete(value);
  }
}

function encodeDate(date: Date, label: string, path: string): JsonValue {
  const time = date.getTime();
  if (!isPythonDatetimeInstant(time)) {
    throw new Error(
      `${label} argument ${path} is a Date Python cannot hold; use a valid Date from the year 1 to 9999`,
    );
  }
  return { __type: "datetime", __var: time / 1000 };
}

function encodeAsset(value: unknown, label: string, path: string): JsonObject {
  const { form } = readAssetExpression(value, `${label} argument ${path}`);
  if (hasWatchers(form)) {
    throw new Error(
      `${label} argument ${path} is an asset with watchers; declare watchers on the asset a Dag ` +
        "uses, not in a Python reference",
    );
  }
  return form;
}

function hasWatchers(form: JsonObject): boolean {
  const { objects, watchers } = form;
  if (Array.isArray(objects)) return objects.some((item) => hasWatchers(item as JsonObject));
  return watchers !== undefined;
}

function unsupported(value: unknown, label: string, path: string): Error {
  return new Error(
    `${label} argument ${path} holds ${describeType(value)}, which a Python reference cannot take; ` +
      "pass a string, a finite number, a boolean, null, an array, a plain object, a Date, " +
      "a timedelta() or an asset",
  );
}
