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

// Builders for the partition mappers, windows and wait policies of `schedules.partitionedAsset()`.
// A builder sends the import path of the Python class and its constructor arguments, and Airflow
// constructs it when it parses the Dag. The builders check what needs no Python and leave the rest,
// such as the timezone name, to Airflow, which names the argument it refuses.

import { checkOptions } from "./assets.js";
import type { JsonObject, JsonValue } from "./client-types.js";
import {
  PartitionMapper,
  readPartitionMapper,
  ROLLUP_MAPPER,
  readWaitPolicy,
  readWindow,
  WaitPolicy,
  Window,
  type PartitionMapperParseForm,
} from "./partition-mapper.js";
import { describeType } from "./plain-json.js";

const MAPPERS = "airflow.partition_mappers.";
const IDENTITY = `${MAPPERS}identity.IdentityMapper`;
const FIXED_KEY = `${MAPPERS}fixed_key.FixedKeyMapper`;
const ALLOWED_KEY = `${MAPPERS}allowed_key.AllowedKeyMapper`;
const CHAIN = `${MAPPERS}chain.ChainMapper`;
const PRODUCT = `${MAPPERS}product.ProductMapper`;
const FAN_OUT = `${MAPPERS}temporal.FanOutMapper`;
const START_OF = {
  hour: `${MAPPERS}temporal.StartOfHourMapper`,
  day: `${MAPPERS}temporal.StartOfDayMapper`,
  week: `${MAPPERS}temporal.StartOfWeekMapper`,
  month: `${MAPPERS}temporal.StartOfMonthMapper`,
  quarter: `${MAPPERS}temporal.StartOfQuarterMapper`,
  year: `${MAPPERS}temporal.StartOfYearMapper`,
} as const;
const WINDOWS = {
  hour: `${MAPPERS}window.HourWindow`,
  day: `${MAPPERS}window.DayWindow`,
  week: `${MAPPERS}window.WeekWindow`,
  month: `${MAPPERS}window.MonthWindow`,
  quarter: `${MAPPERS}window.QuarterWindow`,
  year: `${MAPPERS}window.YearWindow`,
} as const;
const SEGMENT_WINDOW = `${MAPPERS}window.SegmentWindow`;
const WAIT_FOR_ALL = `${MAPPERS}wait_policy.WaitForAll`;
const MINIMUM_COUNT = `${MAPPERS}wait_policy.MinimumCount`;

// What a mapper or window reads a key as, which a rollup needs both sides to agree on. The built-in
// ones are listed; a mapper a plugin registers is not, and Airflow checks it.
const DATE_MAPPERS: ReadonlySet<string> = new Set(Object.values(START_OF));
const TEXT_MAPPERS: ReadonlySet<string> = new Set([
  IDENTITY,
  FIXED_KEY,
  ALLOWED_KEY,
  CHAIN,
  PRODUCT,
  ROLLUP_MAPPER,
  FAN_OUT,
]);
const DATE_WINDOWS: ReadonlySet<string> = new Set(Object.values(WINDOWS));

// The windows a `fanOut` picks the downstream mapper of when the author gives none, as Airflow does.
const DEFAULT_DOWNSTREAM_WINDOWS: ReadonlySet<string> = new Set([
  WINDOWS.day,
  WINDOWS.week,
  WINDOWS.month,
  WINDOWS.quarter,
  WINDOWS.year,
]);

/** What every mapper builder takes. */
export interface MapperOptions {
  /** The most downstream keys one upstream key may map to, a positive integer. Default: no limit. */
  readonly maxDownstreamKeys?: number;
}

/**
 * What the `startOf` builders take. The key is read with `inputFormat` in `timezone`, and the
 * start of the period is written with `outputFormat`, both `strftime` formats.
 */
export interface TemporalMapperOptions extends MapperOptions {
  /** A timezone name such as `"Europe/Amsterdam"`. Default: `"UTC"`. */
  readonly timezone?: string;
  /** Default: `"%Y-%m-%dT%H:%M:%S"`. */
  readonly inputFormat?: string;
  /** Default: the format of the period, such as `"%Y-%m-%d"` for a day. */
  readonly outputFormat?: string;
}

/** What {@link product} takes besides the mappers. */
export interface ProductMapperOptions extends MapperOptions {
  /** What joins the parts of the key. Default: `"|"`. */
  readonly delimiter?: string;
}

/** What {@link rollup} takes. */
export interface RollupOptions extends MapperOptions {
  /** Maps each upstream key to the key of the period it belongs to. */
  readonly upstream: PartitionMapper;
  /** The upstream keys that make up one period. It reads keys as `upstream` does. */
  readonly window: Window;
  /** When the downstream run fires. Default: {@link waitForAll}. */
  readonly waitPolicy?: WaitPolicy;
}

/** What {@link fanOut} takes. */
export interface FanOutOptions extends MapperOptions {
  /** Maps the upstream key to the start of its period. */
  readonly upstream: PartitionMapper;
  /** The members of the period, one downstream run each. */
  readonly window: Window;
  /**
   * Formats each member as a downstream key. Default: the usual one for the window, such as
   * {@link startOfDay} for {@link weekWindow}. {@link hourWindow} and {@link segmentWindow} have
   * none, so they need it.
   */
  readonly downstream?: PartitionMapper;
}

/** Which period a window covers around the upstream key. */
export type Direction = "forward" | "backward";

/** What the temporal window builders take. */
export interface WindowOptions {
  /**
   * `"forward"` is the period that starts at the key, `"backward"` the one that ends at it.
   * Default: `"forward"`.
   */
  readonly direction?: Direction;
}

/** Keep the key as it is. */
export function identity(options: MapperOptions = {}): PartitionMapper {
  const label = "mappers.identity()";
  return mapper(IDENTITY, maxKeys(label, options));
}

/** Map every key to `downstreamKey`, a non-empty string. */
export function fixedKey(downstreamKey: string, options: MapperOptions = {}): PartitionMapper {
  const label = "mappers.fixedKey()";
  if (typeof downstreamKey !== "string" || downstreamKey === "") {
    throw new Error(
      `${label} downstreamKey must be a non-empty string, not ${show(downstreamKey)}`,
    );
  }
  return mapper(FIXED_KEY, { downstream_key: downstreamKey, ...maxKeys(label, options) });
}

/** Keep a key that is one of `allowedKeys` and refuse any other. */
export function allowedKey(
  allowedKeys: readonly string[],
  options: MapperOptions = {},
): PartitionMapper {
  const label = "mappers.allowedKey()";
  return mapper(ALLOWED_KEY, {
    allowed_keys: readStrings(label, "allowedKeys", allowedKeys),
    ...maxKeys(label, options),
  });
}

/** Map a date and time key to the start of its hour, such as `2026-12-16T10`. */
export function startOfHour(options: TemporalMapperOptions = {}): PartitionMapper {
  return temporal("startOfHour", START_OF.hour, options);
}

/** Map a date and time key to the start of its day, such as `2026-12-16`. */
export function startOfDay(options: TemporalMapperOptions = {}): PartitionMapper {
  return temporal("startOfDay", START_OF.day, options);
}

/** Map a date and time key to the Monday of its ISO week, such as `2026-12-14 (W51)`. */
export function startOfWeek(options: TemporalMapperOptions = {}): PartitionMapper {
  return temporal("startOfWeek", START_OF.week, options);
}

/** Map a date and time key to the start of its month, such as `2026-12`. */
export function startOfMonth(options: TemporalMapperOptions = {}): PartitionMapper {
  return temporal("startOfMonth", START_OF.month, options);
}

/** Map a date and time key to the start of its quarter, such as `2026-Q4`. */
export function startOfQuarter(options: TemporalMapperOptions = {}): PartitionMapper {
  return temporal("startOfQuarter", START_OF.quarter, options);
}

/** Map a date and time key to the start of its year, such as `2026`. */
export function startOfYear(options: TemporalMapperOptions = {}): PartitionMapper {
  return temporal("startOfYear", START_OF.year, options);
}

/** Apply two or more mappers one after the other, each to the key the one before it made. */
export function chain(
  mappers: readonly PartitionMapper[],
  options: MapperOptions = {},
): PartitionMapper {
  const label = "mappers.chain()";
  return mapper(CHAIN, {
    mappers: readMappers(label, mappers),
    ...maxKeys(label, options),
  });
}

/**
 * Map each part of a key, split at the delimiter, with its own mapper, and join the results. Two
 * or more mappers, one per part.
 */
export function product(
  mappers: readonly PartitionMapper[],
  options: ProductMapperOptions = {},
): PartitionMapper {
  const label = "mappers.product()";
  const { delimiter, maxDownstreamKeys } = checkOptions(label, options, [
    "delimiter",
    "maxDownstreamKeys",
  ]);
  if (delimiter !== undefined && (typeof delimiter !== "string" || delimiter === "")) {
    throw new Error(`${label} delimiter must be a non-empty string, not ${show(delimiter)}`);
  }
  return mapper(PRODUCT, {
    mappers: readMappers(label, mappers),
    delimiter: delimiter as string | undefined,
    ...maxKeysOf(label, maxDownstreamKeys),
  });
}

/**
 * Wait for every key of `window` to arrive, or as many as `waitPolicy` asks for, then run once for
 * the period they make up. `upstream` and `window` read the key the same way: a `startOf` mapper
 * with a date window, or a mapper that keeps the key as text with {@link segmentWindow}.
 */
export function rollup(options: RollupOptions): PartitionMapper {
  const label = "mappers.rollup()";
  const { upstream, window, waitPolicy, maxDownstreamKeys } = checkOptions(label, options, [
    "upstream",
    "window",
    "waitPolicy",
    "maxDownstreamKeys",
  ]);
  const upstreamForm = readRequired(label, "upstream", upstream, readPartitionMapper);
  const windowForm = readRequired(label, "window", window, readWindow);
  checkSameReading(label, upstreamForm, windowForm);
  return mapper(ROLLUP_MAPPER, {
    upstream_mapper: upstreamForm,
    window: windowForm,
    wait_policy:
      waitPolicy === undefined ? undefined : readWaitPolicy(waitPolicy, `${label} waitPolicy`),
    ...maxKeysOf(label, maxDownstreamKeys),
  });
}

/** Run once for each member of the period that `upstream` maps the key to, as `window` lists them. */
export function fanOut(options: FanOutOptions): PartitionMapper {
  const label = "mappers.fanOut()";
  const { upstream, window, downstream, maxDownstreamKeys } = checkOptions(label, options, [
    "upstream",
    "window",
    "downstream",
    "maxDownstreamKeys",
  ]);
  const upstreamForm = readRequired(label, "upstream", upstream, readPartitionMapper);
  const windowForm = readRequired(label, "window", window, readWindow);
  if (downstream === undefined && !DEFAULT_DOWNSTREAM_WINDOWS.has(windowForm.__type)) {
    throw new Error(
      `${label} needs a downstream mapper for ${className(windowForm.__type)}, which has no ` +
        "default one; pass downstream, such as startOfHour() for an hour",
    );
  }
  return mapper(FAN_OUT, {
    upstream_mapper: upstreamForm,
    window: windowForm,
    downstream_mapper:
      downstream === undefined ? undefined : readPartitionMapper(downstream, `${label} downstream`),
    ...maxKeysOf(label, maxDownstreamKeys),
  });
}

/** The sixty minutes of an hour. */
export function hourWindow(options: WindowOptions = {}): Window {
  return temporalWindow("hourWindow", WINDOWS.hour, options);
}

/** The twenty-four hours of a day. */
export function dayWindow(options: WindowOptions = {}): Window {
  return temporalWindow("dayWindow", WINDOWS.day, options);
}

/** The seven days of a week. */
export function weekWindow(options: WindowOptions = {}): Window {
  return temporalWindow("weekWindow", WINDOWS.week, options);
}

/** The days of a month. */
export function monthWindow(options: WindowOptions = {}): Window {
  return temporalWindow("monthWindow", WINDOWS.month, options);
}

/** The three months of a quarter. */
export function quarterWindow(options: WindowOptions = {}): Window {
  return temporalWindow("quarterWindow", WINDOWS.quarter, options);
}

/** The twelve months of a year. */
export function yearWindow(options: WindowOptions = {}): Window {
  return temporalWindow("yearWindow", WINDOWS.year, options);
}

/** A fixed set of text keys, such as `["eu", "us"]`. Each must be a non-empty string. */
export function segmentWindow(segments: readonly string[]): Window {
  const label = "mappers.segmentWindow()";
  const read = readStrings(label, "segments", segments);
  if (read.length === 0) throw new Error(`${label} needs at least one segment`);
  const empty = read.indexOf("");
  if (empty !== -1) throw new Error(`${label} segments[${empty}] cannot be empty`);
  return new Window({ __type: SEGMENT_WINDOW, __kwargs: { segments: read } });
}

/** Fire once every key of the window has arrived. */
export function waitForAll(): WaitPolicy {
  return new WaitPolicy({ __type: WAIT_FOR_ALL, __kwargs: {} });
}

/**
 * Fire once `n` keys have arrived, or, when `n` is negative, once at most `-n` keys are still
 * missing. `n` is a non-zero integer.
 */
export function minimumCount(n: number): WaitPolicy {
  const label = "mappers.minimumCount()";
  if (!Number.isInteger(n)) {
    throw new Error(`${label} n must be an integer, not ${show(n)}`);
  }
  if (n === 0) {
    throw new Error(
      `${label} n cannot be 0, which would fire even when no key has arrived; ` +
        "use waitForAll() to wait for every key",
    );
  }
  return new WaitPolicy({ __type: MINIMUM_COUNT, __kwargs: { n } });
}

// A value left undefined is an option the author did not set, which Airflow defaults.
function build<T>(
  Class: new (form: PartitionMapperParseForm) => T,
  path: string,
  kwargs: Record<string, JsonValue | undefined>,
): T {
  const given = Object.entries(kwargs).filter(([, value]) => value !== undefined);
  return new Class({ __type: path, __kwargs: Object.fromEntries(given) as JsonObject });
}

function mapper(path: string, kwargs: Record<string, JsonValue | undefined>): PartitionMapper {
  return build(PartitionMapper, path, kwargs);
}

function maxKeys(label: string, options: unknown): { max_downstream_keys?: number } {
  const { maxDownstreamKeys } = checkOptions(label, options, ["maxDownstreamKeys"]);
  return maxKeysOf(label, maxDownstreamKeys);
}

function maxKeysOf(label: string, value: unknown): { max_downstream_keys?: number } {
  if (value === undefined) return {};
  if (!Number.isInteger(value) || (value as number) < 1) {
    throw new Error(`${label} maxDownstreamKeys must be a positive integer, not ${show(value)}`);
  }
  return { max_downstream_keys: value as number };
}

function temporal(name: string, path: string, options: TemporalMapperOptions): PartitionMapper {
  const label = `mappers.${name}()`;
  const { timezone, inputFormat, outputFormat, maxDownstreamKeys } = checkOptions(label, options, [
    "timezone",
    "inputFormat",
    "outputFormat",
    "maxDownstreamKeys",
  ]);
  if (timezone !== undefined && (typeof timezone !== "string" || timezone.trim() === "")) {
    throw new Error(
      `${label} timezone must be a name such as "Europe/Amsterdam", not ${show(timezone)}`,
    );
  }
  for (const [option, value] of [
    ["inputFormat", inputFormat],
    ["outputFormat", outputFormat],
  ] as const) {
    if (value !== undefined && typeof value !== "string") {
      throw new Error(`${label} ${option} must be a string, not ${show(value)}`);
    }
  }
  return mapper(path, {
    timezone: timezone as string | undefined,
    input_format: inputFormat as string | undefined,
    output_format: outputFormat as string | undefined,
    ...maxKeysOf(label, maxDownstreamKeys),
  });
}

function temporalWindow(name: string, path: string, options: WindowOptions): Window {
  const label = `mappers.${name}()`;
  const { direction } = checkOptions(label, options, ["direction"]);
  if (direction !== undefined && direction !== "forward" && direction !== "backward") {
    throw new Error(`${label} direction must be "forward" or "backward", not ${show(direction)}`);
  }
  return build(Window, path, { direction: direction as Direction | undefined });
}

function readStrings(label: string, name: string, value: unknown): string[] {
  if (!Array.isArray(value)) {
    throw new Error(`${label} ${name} must be an array of strings, not ${describeType(value)}`);
  }
  return value.map((item: unknown, index) => {
    if (typeof item !== "string") {
      throw new Error(`${label} ${name}[${index}] must be a string, not ${describeType(item)}`);
    }
    return item;
  });
}

function readMappers(label: string, value: unknown): PartitionMapperParseForm[] {
  if (!Array.isArray(value)) {
    throw new Error(`${label} needs an array of mappers, not ${describeType(value)}`);
  }
  if (value.length < 2) throw new Error(`${label} needs two or more mappers, not ${value.length}`);
  return value.map((item: unknown, index) =>
    readPartitionMapper(item, `${label} mappers[${index}]`),
  );
}

function readRequired(
  label: string,
  name: string,
  value: unknown,
  read: (value: unknown, label: string) => PartitionMapperParseForm,
): PartitionMapperParseForm {
  if (value === undefined) throw new Error(`${label} needs ${name}`);
  return read(value, `${label} ${name}`);
}

function checkSameReading(
  label: string,
  upstream: PartitionMapperParseForm,
  window: PartitionMapperParseForm,
): void {
  const windowReadsDates = DATE_WINDOWS.has(window.__type);
  const upstreamReadsDates = DATE_MAPPERS.has(upstream.__type);
  const known =
    (windowReadsDates || window.__type === SEGMENT_WINDOW) &&
    (upstreamReadsDates || TEXT_MAPPERS.has(upstream.__type));
  if (!known || windowReadsDates === upstreamReadsDates) return;
  const reads = (dates: boolean) => (dates ? "dates" : "text");
  throw new Error(
    `${label} upstream and window must read the key the same way, but ` +
      `${className(upstream.__type)} reads ${reads(upstreamReadsDates)} and ` +
      `${className(window.__type)} reads ${reads(windowReadsDates)}`,
  );
}

function className(path: string): string {
  return path.slice(path.lastIndexOf(".") + 1);
}

function show(value: unknown): string {
  if (typeof value === "string") return JSON.stringify(value);
  return typeof value === "number" ? String(value) : describeType(value);
}
