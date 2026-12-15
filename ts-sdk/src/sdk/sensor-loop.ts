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

// The poke loop of a sensor, a port of Python's `BaseSensorOperator.execute`. It is independent of
// the runner: it takes the clock, the signal and the log as input, and says what the run ends with.

import { createHash } from "node:crypto";

import { errorMessage, errorStack } from "./error-message.js";
import { SensorTimeoutError } from "./signals.js";
import { SkipError } from "./skip.js";
import { TaskTimeoutError } from "./task.js";
import type { PokeResult, ResolvedSensorSettings } from "./sensor-settings.js";

/** How a run of the loop ends: the sensor is done, or Airflow runs the task again at `at`. */
export type PokeOutcome<T> =
  | { readonly kind: "done"; readonly value: T | undefined }
  | { readonly kind: "reschedule"; readonly at: Date };

/** Time and sleep, so a test can run the loop without waiting. Both clocks count milliseconds. */
export interface PokeClock {
  /** Wall-clock time, as `Date.now()`. */
  now(): number;
  /** Time that never goes backwards, as `performance.now()`. */
  monotonic(): number;
  /** Wait `ms`, or reject with the signal's reason when it aborts. */
  sleep(ms: number, signal: AbortSignal): Promise<void>;
}

export interface PokeLoopInput<T> {
  readonly dagId: string;
  readonly taskId: string;
  readonly settings: ResolvedSensorSettings;
  readonly poke: () => PokeResult<T> | Promise<PokeResult<T>>;
  /** When the task was first rescheduled. `null` on its first run, which starts the clock now. */
  readonly firstRescheduleStart: Date | null;
  readonly signal: AbortSignal;
  readonly log: {
    info(message: string): void;
    error(message: string): void;
  };
  readonly clock?: PokeClock;
}

// setTimeout fires at once for a delay past this (about 24.8 days), so a longer wait re-arms it.
const MAX_TIMER_MS = 2 ** 31 - 1;

// Python caps a backoff at `timedelta.max.total_seconds() - 1`.
const MAX_INTERVAL_SECONDS = 86_399_999_999_998;

const SYSTEM_CLOCK: PokeClock = {
  now: () => Date.now(),
  monotonic: () => performance.now(),
  sleep: (ms, signal) =>
    new Promise<void>((resolve, reject) => {
      if (signal.aborted) {
        reject(signal.reason);
        return;
      }
      let timer: ReturnType<typeof setTimeout> | undefined;
      const onAbort = () => {
        clearTimeout(timer);
        reject(signal.reason);
      };
      const arm = (leftMs: number) => {
        if (leftMs > MAX_TIMER_MS) {
          timer = setTimeout(() => arm(leftMs - MAX_TIMER_MS), MAX_TIMER_MS);
          return;
        }
        timer = setTimeout(() => {
          signal.removeEventListener("abort", onAbort);
          resolve();
        }, leftMs);
      };
      signal.addEventListener("abort", onAbort, { once: true });
      arm(ms);
    }),
};

/** What `nextPokeInterval` needs to know about the run so far. */
export interface PokeIntervalInput {
  readonly dagId: string;
  readonly taskId: string;
  readonly settings: ResolvedSensorSettings;
  /** Names the start of the run in the jitter's hash, so a task's pokes get the same jitter each run. */
  readonly startedAt: string;
  /** Seconds since the run started. */
  readonly runDuration: number;
  /** How many pokes ran, counting the current one. */
  readonly pokeCount: number;
}

// `min_backoff` plus the jitter, which keeps many sensors from poking at once.
function backoffWithJitter(input: PokeIntervalInput, pokeCount: number): number {
  const { dagId, taskId, settings, startedAt } = input;
  const minBackoff = Math.min(
    Math.max(Math.trunc(settings.pokeInterval * 2 ** (pokeCount - 2)), 1),
    MAX_INTERVAL_SECONDS,
  );
  const digest = createHash("sha1")
    .update(`${dagId}#${taskId}#${startedAt}#${pokeCount}`)
    .digest("hex");
  const jitter = Number(BigInt(`0x${digest}`) % BigInt(minBackoff));
  return Math.min(minBackoff + jitter, MAX_INTERVAL_SECONDS);
}

/**
 * Seconds to wait before the next poke. Without `exponentialBackoff` it is `pokeInterval`. With it,
 * Python's formula: the wait doubles with each poke, gets a jitter, and is capped by `maxWait` and
 * by the time left before `timeout`. In `reschedule` mode the run does not know how many pokes ran,
 * so the count is estimated from the time since the run started, as Python does.
 */
export function nextPokeInterval(input: PokeIntervalInput): number {
  const { settings, runDuration } = input;
  if (!settings.exponentialBackoff) return settings.pokeInterval;
  let pokeCount = input.pokeCount;
  if (settings.mode === "reschedule") {
    let cumulative = 0;
    let estimated = 0;
    while (cumulative <= runDuration) {
      estimated += 1;
      cumulative += backoffWithJitter(input, estimated);
    }
    pokeCount = estimated || pokeCount;
  }
  const delay = backoffWithJitter(input, pokeCount);
  let interval = Math.min(settings.timeout - Math.trunc(runDuration), delay);
  if (settings.maxWait) interval = Math.min(settings.maxWait, interval);
  return Math.max(interval, 0);
}

function normalizePoke<T>(
  label: string,
  result: unknown,
): { readonly done: boolean; readonly value: T | undefined } {
  if (typeof result === "boolean") return { done: result, value: undefined };
  if (typeof result === "object" && result !== null && "done" in result) {
    const { done, value } = result as { done: unknown; value?: T };
    if (typeof done === "boolean") return { done, value };
  }
  const got =
    typeof result === "object" && result !== null ? "an object without done" : String(result);
  throw new TypeError(`poke of ${label} must return a boolean or { done, value }, got ${got}`);
}

/**
 * Poke until the sensor is done, then return. A poke that is not done in `reschedule` mode returns
 * the time to run again, and in `poke` mode it sleeps first. The sensor fails with a
 * {@link SensorTimeoutError} once `timeout` passes, or with a {@link SkipError} under `softFail`.
 */
export async function runPokeLoop<T>(input: PokeLoopInput<T>): Promise<PokeOutcome<T>> {
  const { dagId, taskId, settings, signal, log } = input;
  const clock = input.clock ?? SYSTEM_CLOCK;
  const label = `Dag "${dagId}" task "${taskId}"`;
  const reschedule = settings.mode === "reschedule";

  let startedAt: string;
  let runDuration: () => number;
  if (reschedule) {
    const start = (input.firstRescheduleStart ?? new Date(clock.now())).getTime();
    startedAt = new Date(start).toISOString();
    runDuration = () => (clock.now() - start) / 1000;
  } else {
    const start = clock.monotonic();
    startedAt = String(start);
    runDuration = () => (clock.monotonic() - start) / 1000;
  }

  for (let pokeCount = 1; ; pokeCount++) {
    const { done, value } = normalizePoke<T>(label, await pokeOnce(input));
    if (done) {
      log.info("Success criteria met. Exiting.");
      return { kind: "done", value };
    }

    const duration = runDuration();
    if (duration > settings.timeout) {
      const message =
        `Sensor has timed out; run duration of ${Number(duration.toFixed(3))} seconds exceeds ` +
        `the specified timeout of ${settings.timeout}.`;
      throw settings.softFail ? new SkipError(message) : new SensorTimeoutError(message);
    }

    const interval = nextPokeInterval({
      dagId,
      taskId,
      settings,
      startedAt,
      runDuration: duration,
      pokeCount,
    });
    if (settings.exponentialBackoff) log.info(`new ${settings.mode} interval is ${interval}`);
    if (reschedule) return { kind: "reschedule", at: new Date(clock.now() + interval * 1000) };
    log.info(`Sensor not done, poking again in ${interval} seconds`);
    await clock.sleep(interval * 1000, signal);
  }
}

// One poke. A failure ends the sensor as a skip or an error, or counts as not done under
// `silentFail`, in the order Python applies them.
async function pokeOnce<T>(input: PokeLoopInput<T>): Promise<PokeResult<T>> {
  const { settings, log } = input;
  try {
    return await input.poke();
  } catch (err) {
    if (err instanceof SensorTimeoutError || err instanceof TaskTimeoutError) {
      if (settings.softFail) throw new SkipError("Skipping due to softFail is set to true.");
      if (settings.neverFail) throw new SkipError("Skipping due to neverFail is set to true.");
      throw err;
    }
    if (err instanceof SkipError) throw err;
    if (settings.silentFail) {
      log.error(`Sensor poke failed:\n${errorStack(err) ?? errorMessage(err)}`);
      return false;
    }
    if (settings.neverFail) throw new SkipError("Skipping due to neverFail is set to true.");
    throw err;
  }
}
