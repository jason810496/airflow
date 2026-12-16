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

// Builders for the schedules a cron string cannot say, each a `Timetable` to pass as the `schedule`
// of a Dag. A builder sends the import path of the Python class and its constructor arguments, and
// Airflow constructs it when it parses the Dag, so the SDK copies no class's own serialization.
// Durations are seconds. The builders check what needs no Python and leave the rest, such as the
// timezone name, to Airflow, which names the argument it refuses.

import { readAssetExpression, type AssetExpression, type AssetLike } from "./assets.js";
import type { JsonObject, JsonValue } from "./client-types.js";
import { isCronExpression } from "./cron.js";
import { DUPLICATE_COPY_HINT } from "./brand.js";
import { isPlainRecord } from "./dag.js";
import {
  isRollup,
  type PartitionMapper,
  type PartitionMapperParseForm,
  readPartitionMapper,
} from "./partition-mapper.js";
import { describeType } from "./plain-json.js";
import { isPythonDatetimeInstant } from "./python-kwargs.js";
import { hasTimetableBrand, Timetable, timetableParseForm } from "./timetable.js";

const CRON_TRIGGER = "airflow.timetables.trigger.CronTriggerTimetable";
const CRON_DATA_INTERVAL = "airflow.timetables.interval.CronDataIntervalTimetable";
const MULTIPLE_CRON = "airflow.timetables.trigger.MultipleCronTriggerTimetable";
const CRON_PARTITION = "airflow.timetables.trigger.CronPartitionTimetable";
const DELTA_TRIGGER = "airflow.timetables.trigger.DeltaTriggerTimetable";
const DELTA_DATA_INTERVAL = "airflow.timetables.interval.DeltaDataIntervalTimetable";
const EVENTS = "airflow.timetables.events.EventsTimetable";
const ONCE = "airflow.timetables.simple.OnceTimetable";
const CONTINUOUS = "airflow.timetables.simple.ContinuousTimetable";
const NULL = "airflow.timetables.simple.NullTimetable";
const PARTITIONED_AT_RUNTIME = "airflow.timetables.simple.PartitionedAtRuntime";
const ASSET_TRIGGERED = "airflow.timetables.simple.AssetTriggeredTimetable";
const ASSET_OR_TIME = "airflow.timetables.assets.AssetOrTimeSchedule";
const ASSET_AND_TIME = "airflow.timetables.assets.AssetAndTimeSchedule";
const PARTITIONED_ASSET = "airflow.timetables.simple.PartitionedAssetTimetable";

// The timetables that hold an asset condition, which another one cannot wrap.
const ASSET_TIMETABLES: ReadonlySet<string> = new Set([
  ASSET_TRIGGERED,
  ASSET_OR_TIME,
  ASSET_AND_TIME,
  PARTITIONED_ASSET,
]);

/**
 * When the first run of a cron schedule is created for a Dag with no earlier run: `true` runs the
 * most recent possible run at once, `false` waits for the next scheduled time, and a number of
 * seconds runs the most recent one if its data interval ended that recently.
 */
export type RunImmediately = boolean | number;

/** What {@link cron} and {@link multipleCron} take besides the schedule. */
export interface CronOptions {
  /** The data interval of each run, in seconds. Default: 0. */
  readonly interval?: number;
  /** Default: `false`. */
  readonly runImmediately?: RunImmediately;
}

/** What {@link cronPartition} takes besides the schedule. */
export interface CronPartitionOptions {
  /**
   * How many cron intervals the partition date lies from the run date: 1 is one interval after,
   * -1 one before. Default: Airflow's.
   */
  readonly runOffset?: number;
  /** Default: `false`. */
  readonly runImmediately?: RunImmediately;
  /** How the partition date becomes the partition key, as a `strftime` format. Default: Airflow's. */
  readonly keyFormat?: string;
}

/** What {@link delta} takes besides the duration. */
export interface DeltaOptions {
  /** The data interval of each run, in seconds. Default: 0. */
  readonly interval?: number;
}

/** What {@link events} takes besides the dates. */
export interface EventsOptions {
  /** Whether a manual run takes the most recent event rather than the current time. Default: `false`. */
  readonly restrictToEvents?: boolean;
  /** The name the UI shows for the schedule. Default: the number of events. */
  readonly description?: string;
}

/** What {@link asset} and {@link assetOrTime} take besides the condition. */
export interface AssetScheduleOptions {
  /**
   * Whether one Dag run consumes every event that has queued. Left out, it takes Airflow's
   * default: `[scheduler] batch_asset_events`, which is on for a condition that combines assets
   * with `and`. `false` is an error for such a condition.
   */
  readonly batchAssetEvents?: boolean;
}

/** What {@link partitionedAsset} takes besides the condition. */
export interface PartitionedAssetOptions extends AssetScheduleOptions {
  /** Maps the partition key of an asset that has no mapper of its own. Default: `identity()`. */
  readonly defaultMapper?: PartitionMapper;
  /**
   * A mapper for each asset or reference, as `[asset, mapper]` pairs. An alias takes none, as
   * Airflow does not partition the events of an alias.
   */
  readonly mappers?: readonly (readonly [AssetLike, PartitionMapper])[];
}

/**
 * Run at the times of a cron expression or preset such as `"@daily"`, read in `timezone`, a name
 * such as `"Europe/Amsterdam"`. A run starts at the scheduled time and has the data interval
 * `interval`.
 */
export function cron(expression: string, timezone: string, options: CronOptions = {}): Timetable {
  const label = "schedules.cron()";
  const { interval, runImmediately } = readOptions(label, options, ["interval", "runImmediately"]);
  return build(CRON_TRIGGER, {
    expression: readCron(label, "expression", expression),
    timezone: readTimezone(label, timezone),
    interval: readInterval(label, interval),
    run_immediately: readRunImmediately(label, runImmediately),
  });
}

/**
 * Run at the times of a cron expression or preset, read in `timezone`, where the expression sets
 * the data interval of each run. A run starts when its interval ends.
 */
export function cronDataInterval(expression: string, timezone: string): Timetable {
  const label = "schedules.cronDataInterval()";
  return build(CRON_DATA_INTERVAL, {
    expression: readCron(label, "expression", expression),
    timezone: readTimezone(label, timezone),
  });
}

/** Run whenever any one of the cron expressions or presets fires, at most once for a given time. */
export function multipleCron(
  expressions: readonly string[],
  timezone: string,
  options: CronOptions = {},
): Timetable {
  const label = "schedules.multipleCron()";
  const { interval, runImmediately } = readOptions(label, options, ["interval", "runImmediately"]);
  if (!Array.isArray(expressions) || expressions.length === 0) {
    throw new Error(
      `${label} needs an array of at least one cron expression, not ${describeType(expressions)}`,
    );
  }
  return build(MULTIPLE_CRON, {
    crons: expressions.map((expression: unknown, index) =>
      readCron(label, `expressions[${index}]`, expression),
    ),
    timezone: readTimezone(label, timezone),
    interval: readInterval(label, interval),
    run_immediately: readRunImmediately(label, runImmediately),
  });
}

/**
 * Run at the times of a cron expression or preset, read in `timezone`, and give each run the
 * partition key of its partition date.
 */
export function cronPartition(
  expression: string,
  timezone: string,
  options: CronPartitionOptions = {},
): Timetable {
  const label = "schedules.cronPartition()";
  const { runOffset, runImmediately, keyFormat } = readOptions(label, options, [
    "runOffset",
    "runImmediately",
    "keyFormat",
  ]);
  if (runOffset !== undefined && !Number.isInteger(runOffset)) {
    throw new Error(`${label} runOffset must be an integer, not ${describeValue(runOffset)}`);
  }
  if (keyFormat !== undefined && typeof keyFormat !== "string") {
    throw new Error(`${label} keyFormat must be a string, not ${describeType(keyFormat)}`);
  }
  return build(CRON_PARTITION, {
    cron: readCron(label, "expression", expression),
    timezone: readTimezone(label, timezone),
    run_offset: runOffset as number | undefined,
    run_immediately: readRunImmediately(label, runImmediately),
    key_format: keyFormat,
  });
}

/** Run every `seconds` seconds, a run starting at the beginning of its period. */
export function delta(seconds: number, options: DeltaOptions = {}): Timetable {
  const label = "schedules.delta()";
  const { interval } = readOptions(label, options, ["interval"]);
  return build(DELTA_TRIGGER, {
    delta: readPeriod(label, seconds),
    interval: readInterval(label, interval),
  });
}

/** Run every `seconds` seconds, where the period is the data interval of each run. */
export function deltaDataInterval(seconds: number): Timetable {
  return build(DELTA_DATA_INTERVAL, {
    delta: readPeriod("schedules.deltaDataInterval()", seconds),
  });
}

/**
 * Run at each of the listed times. A date is a `Date` or an ISO 8601 string with an offset, such
 * as `"2026-12-31T00:00:00+01:00"`. The order does not matter.
 */
export function events(dates: readonly (Date | string)[], options: EventsOptions = {}): Timetable {
  const label = "schedules.events()";
  const { restrictToEvents, description } = readOptions(label, options, [
    "restrictToEvents",
    "description",
  ]);
  if (!Array.isArray(dates)) {
    throw new Error(`${label} needs an array of dates, not ${describeType(dates)}`);
  }
  if (restrictToEvents !== undefined && typeof restrictToEvents !== "boolean") {
    throw new Error(`${label} restrictToEvents must be true or false`);
  }
  if (description !== undefined && typeof description !== "string") {
    throw new Error(`${label} description must be a string, not ${describeType(description)}`);
  }
  const sorted = dates
    .map((date: unknown, index) => readEventDate(label, date, index))
    .sort((a, b) => a.instant - b.instant);
  return build(EVENTS, {
    event_dates: sorted.map(({ text }) => text),
    restrict_to_events: restrictToEvents,
    description,
  });
}

/** Run once, as `"@once"` does. */
export function once(): Timetable {
  return build(ONCE);
}

/** Start a run as soon as the previous one ends, as `"@continuous"` does. */
export function continuous(): Timetable {
  return build(CONTINUOUS);
}

/** Never schedule a run, as a Dag with no `schedule` does. Runs come from a trigger or the UI. */
export function none(): Timetable {
  return build(NULL);
}

/** Never schedule a run. The partition key of each run is set when something triggers it. */
export function partitionedAtRuntime(): Timetable {
  return build(PARTITIONED_AT_RUNTIME);
}

/** Run the Dag when the asset condition is met. */
export function asset(condition: AssetExpression, options: AssetScheduleOptions = {}): Timetable {
  const label = "schedules.asset()";
  const { form, requiresBatching } = readAssetExpression(condition, `${label} condition`);
  const { batchAssetEvents } = readOptions(label, options, ["batchAssetEvents"]);
  return build(ASSET_TRIGGERED, {
    assets: form,
    batch_asset_events: readBatchOption(
      label,
      batchAssetEvents,
      requiresBatching ? AND_BATCHES : undefined,
    ),
  });
}

/**
 * Run the Dag when the asset condition is met, and also at the times of `timetable`. `timetable`
 * is a time-based schedule from this module or `timetableRef()`.
 */
export function assetOrTime(
  condition: AssetExpression,
  timetable: Timetable,
  options: AssetScheduleOptions = {},
): Timetable {
  const label = "schedules.assetOrTime()";
  const { form, requiresBatching } = readAssetExpression(condition, `${label} condition`);
  const nested = readNested(label, timetable);
  const { batchAssetEvents } = readOptions(label, options, ["batchAssetEvents"]);
  return build(ASSET_OR_TIME, {
    assets: form,
    timetable: nested,
    batch_asset_events: readBatchOption(
      label,
      batchAssetEvents,
      requiresBatching ? AND_BATCHES : undefined,
    ),
  });
}

/**
 * Run the Dag at the times of `timetable` once the asset condition is met. `timetable` is a
 * time-based schedule from this module or `timetableRef()`.
 */
export function assetAndTime(condition: AssetExpression, timetable: Timetable): Timetable {
  const label = "schedules.assetAndTime()";
  const { form } = readAssetExpression(condition, `${label} condition`);
  return build(ASSET_AND_TIME, { assets: form, timetable: readNested(label, timetable) });
}

/**
 * Run the Dag for each partition key its assets have events for, when the asset condition is
 * met. `defaultMapper` and `mappers` say how the partition key of an upstream event becomes the
 * key of the Dag run. A run of a Dag with a rollup mapper waits for the events of the whole
 * period.
 */
export function partitionedAsset(
  condition: AssetExpression,
  options: PartitionedAssetOptions = {},
): Timetable {
  const label = "schedules.partitionedAsset()";
  const { form, requiresBatching } = readAssetExpression(condition, `${label} condition`);
  const { defaultMapper, mappers, batchAssetEvents } = readOptions(label, options, [
    "defaultMapper",
    "mappers",
    "batchAssetEvents",
  ]);
  const defaultForm =
    defaultMapper === undefined
      ? undefined
      : readPartitionMapper(defaultMapper, `${label} defaultMapper`);
  const pairs = mappers === undefined ? undefined : readMapperPairs(label, mappers);
  const rollsUp = [defaultForm, ...(pairs ?? []).map(([, mapper]) => mapper)].some(
    (mapper) => mapper !== undefined && isRollup(mapper),
  );
  const requiredBecause = requiresBatching ? AND_BATCHES : rollsUp ? ROLLUP_BATCHES : undefined;
  return build(PARTITIONED_ASSET, {
    assets: form,
    default_mapper: defaultForm,
    mappers: pairs,
    batch_asset_events: readBatchOption(label, batchAssetEvents, requiredBecause),
  });
}

// A value left undefined is an option the author did not set, which Airflow defaults.
function build(path: string, kwargs: Record<string, JsonValue | undefined> = {}): Timetable {
  const given = Object.entries(kwargs).filter(([, value]) => value !== undefined);
  return new Timetable({ __type: path, __kwargs: Object.fromEntries(given) as JsonObject });
}

function readOptions(
  label: string,
  options: unknown,
  known: readonly string[],
): Readonly<Record<string, unknown>> {
  if (!isPlainRecord(options)) {
    throw new Error(`${label} options must be an object, not ${describeType(options)}`);
  }
  for (const key of Reflect.ownKeys(options)) {
    if (typeof key !== "string" || !known.includes(key)) {
      throw new Error(`Unknown option "${String(key)}" for ${label}`);
    }
  }
  return options;
}

// Why Airflow refuses `batchAssetEvents: false`, in the words of the error.
const AND_BATCHES =
  "a condition that combines assets with and(), which needs the events of every asset batched";
const ROLLUP_BATCHES = "a rollup mapper, which needs the events of every upstream key batched";

function readBatchOption(
  label: string,
  batch: unknown,
  requiredBecause: string | undefined,
): boolean | undefined {
  if (batch !== undefined && typeof batch !== "boolean") {
    throw new Error(`${label} batchAssetEvents must be true or false`);
  }
  if (batch === false && requiredBecause !== undefined) {
    throw new Error(`${label} cannot set batchAssetEvents to false for ${requiredBecause}`);
  }
  return batch;
}

function readCron(label: string, name: string, value: unknown): string {
  if (typeof value === "string" && isCronExpression(value)) return value;
  const found = typeof value === "string" ? JSON.stringify(value) : describeType(value);
  const hint =
    value === "@once"
      ? "; use schedules.once() to run once"
      : value === "@continuous"
        ? "; use schedules.continuous() to run back to back"
        : "";
  throw new Error(
    `${label} ${name} must be a cron expression or a preset such as "@daily", not ${found}${hint}`,
  );
}

function readTimezone(label: string, value: unknown): string {
  if (typeof value === "string" && value.trim() !== "") return value;
  const found = typeof value === "string" ? JSON.stringify(value) : describeType(value);
  throw new Error(`${label} timezone must be a name such as "Europe/Amsterdam", not ${found}`);
}

function readSeconds(label: string, name: string, value: unknown): number {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  throw new Error(
    `${label} ${name} must be a finite number of seconds, not ${describeValue(value)}`,
  );
}

function readInterval(label: string, value: unknown): number | undefined {
  if (value === undefined) return undefined;
  const seconds = readSeconds(label, "interval", value);
  if (seconds < 0) throw new Error(`${label} interval cannot be negative`);
  return seconds;
}

function readPeriod(label: string, value: unknown): number {
  const seconds = readSeconds(label, "duration", value);
  if (seconds <= 0) throw new Error(`${label} duration must be more than 0 seconds`);
  return seconds;
}

function readRunImmediately(label: string, value: unknown): RunImmediately | undefined {
  if (value === undefined || typeof value === "boolean") return value;
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
  throw new Error(
    `${label} runImmediately must be true, false or a number of seconds, not ${describeValue(value)}`,
  );
}

function describeValue(value: unknown): string {
  return typeof value === "number" ? String(value) : describeType(value);
}

// An ISO 8601 date and time with an offset: a `Z` or `+hh:mm`. `Date.parse` reads one without as
// local time, which Python's `datetime` would hold as naive.
const OFFSET_DATE_TIME =
  /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,6}))?)?(Z|[+-]\d{2}:\d{2})$/;

interface EventDate {
  readonly instant: number;
  readonly text: string;
}

function readEventDate(label: string, value: unknown, index: number): EventDate {
  const where = `${label} dates[${index}]`;
  if (value instanceof Date) {
    const instant = value.getTime();
    if (!isPythonDatetimeInstant(instant)) {
      throw new Error(
        `${where} is a Date Python cannot hold; use a valid Date from the year 1 to 9999`,
      );
    }
    return { instant, text: value.toISOString() };
  }
  if (typeof value !== "string") {
    throw new Error(
      `${where} must be a Date or an ISO 8601 string with an offset, not ${describeType(value)}`,
    );
  }
  const instant = parseOffsetDateTime(value);
  if (instant === undefined) {
    throw new Error(
      `${where} must be an ISO 8601 date and time with an offset, such as ` +
        `"2026-12-31T00:00:00+01:00" or "2026-12-31T00:00:00Z", not ${JSON.stringify(value)}`,
    );
  }
  return { instant, text: value };
}

function parseOffsetDateTime(text: string): number | undefined {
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

function readMapperPairs(label: string, value: unknown): [JsonObject, PartitionMapperParseForm][] {
  if (!Array.isArray(value)) {
    throw new Error(
      `${label} mappers must be an array of [asset, mapper] pairs, not ${describeType(value)}`,
    );
  }
  return value.map((pair: unknown, index) => {
    const where = `${label} mappers[${index}]`;
    if (!Array.isArray(pair) || pair.length !== 2) {
      throw new Error(`${where} must be an [asset, mapper] pair, not ${describeType(pair)}`);
    }
    const [asset, mapper] = pair as [unknown, unknown];
    const { form } = readAssetExpression(asset, `${where} asset`);
    if (form.__type === "asset_alias") {
      throw new Error(
        `${where} asset cannot be an alias, as Airflow does not partition the events of an alias`,
      );
    }
    if (form.__type === "asset_all" || form.__type === "asset_any") {
      throw new Error(`${where} asset must be an asset or a reference, not a condition of them`);
    }
    return [form, readPartitionMapper(mapper, `${where} mapper`)];
  });
}

function readNested(label: string, value: unknown): JsonObject {
  if (value instanceof Timetable) {
    const form = timetableParseForm(value);
    if (form.__type === NULL) {
      throw new Error(`${label} timetable cannot be schedules.none(), which never schedules a run`);
    }
    if (ASSET_TIMETABLES.has(form.__type)) {
      throw new Error(`${label} timetable cannot take assets, as it already waits on them`);
    }
    return { ...form };
  }
  if (hasTimetableBrand(value)) throw new Error(`${label} timetable ${DUPLICATE_COPY_HINT}`);
  const hint =
    typeof value === "string"
      ? "; for a cron expression, use schedules.cron() or cronDataInterval()"
      : "";
  throw new Error(
    `${label} timetable must be a schedule built with schedules or timetableRef(), not ` +
      `${typeof value === "string" ? JSON.stringify(value) : describeType(value)}${hint}`,
  );
}
