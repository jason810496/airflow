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
  nextPokeInterval,
  runPokeLoop,
  type PokeClock,
  type PokeLoopInput,
  type PokeOutcome,
} from "../../src/sdk/sensor-loop.js";
import {
  resolveSensorSettings,
  type PokeResult,
  type SensorSettings,
} from "../../src/sdk/sensor-settings.js";
import { SensorTimeoutError } from "../../src/sdk/signals.js";
import { SkipError } from "../../src/sdk/skip.js";
import { TaskTimeoutError } from "../../src/sdk/task.js";

const START = Date.parse("2026-12-15T10:00:00.000Z");

/** A clock a test moves by hand. `sleep` advances both clocks and returns at once. */
class FakeClock implements PokeClock {
  wall = START;
  mono = 5_000;
  readonly sleeps: number[] = [];

  now(): number {
    return this.wall;
  }

  monotonic(): number {
    return this.mono;
  }

  advance(ms: number): void {
    this.wall += ms;
    this.mono += ms;
  }

  async sleep(ms: number, signal: AbortSignal): Promise<void> {
    if (signal.aborted) throw signal.reason;
    this.sleeps.push(ms);
    this.advance(ms);
  }
}

function settingsOf(settings: SensorSettings): ReturnType<typeof resolveSensorSettings> {
  return resolveSensorSettings('Dag "d" task "t"', { pokeInterval: 2, timeout: 100, ...settings });
}

function harness(settings: SensorSettings = {}, firstRescheduleStart: Date | null = null) {
  const clock = new FakeClock();
  const info = vi.fn<(message: string) => void>();
  const error = vi.fn<(message: string) => void>();
  const run = <T>(poke: () => PokeResult<T> | Promise<PokeResult<T>>, signal?: AbortSignal) =>
    runPokeLoop<T>({
      dagId: "d",
      taskId: "t",
      settings: settingsOf(settings),
      poke,
      firstRescheduleStart,
      signal: signal ?? new AbortController().signal,
      log: { info, error },
      clock,
    } satisfies PokeLoopInput<T>);
  return { clock, info, error, run };
}

/** A poke that returns `results` in turn, then the last one for ever. */
function sequence<T>(...results: PokeResult<T>[]): () => PokeResult<T> {
  let call = 0;
  return () => results[Math.min(call++, results.length - 1)] as PokeResult<T>;
}

describe("runPokeLoop in poke mode", () => {
  it("pokes until done, sleeping pokeInterval in between, and returns the value", async () => {
    const { clock, info, run } = harness({ pokeInterval: 2 });
    const poke = vi.fn(
      sequence<string>(false, false, { done: false, value: "no" }, { done: true, value: "yes" }),
    );

    const outcome = await run(poke);

    expect(outcome).toEqual({ kind: "done", value: "yes" });
    expect(poke).toHaveBeenCalledTimes(4);
    expect(clock.sleeps).toEqual([2000, 2000, 2000]);
    expect(info).toHaveBeenCalledWith("Sensor not done, poking again in 2 seconds");
    expect(info).toHaveBeenLastCalledWith("Success criteria met. Exiting.");
  });

  it.each<[string, PokeResult<number>, number | undefined]>([
    ["true", true, undefined],
    ["{ done: true }", { done: true }, undefined],
    ["{ done: true, value: 0 }", { done: true, value: 0 }, 0],
    ["{ done: true, value: undefined }", { done: true, value: undefined }, undefined],
  ])("ends on %s", async (_name, result, value) => {
    const { run } = harness();
    expect(await run(() => result)).toEqual({ kind: "done", value });
  });

  it("awaits an async poke", async () => {
    const { run } = harness();
    const poke = vi.fn(async () => ({ done: true, value: "late" }));
    expect(await run(poke)).toEqual({ kind: "done", value: "late" });
  });

  it("fails with a SensorTimeoutError once the run is past its timeout", async () => {
    const { clock, run } = harness({ pokeInterval: 2, timeout: 5 });
    const poke = vi.fn(() => false);

    const failure = await run(poke).catch((err: unknown) => err);

    expect(failure).toBeInstanceOf(SensorTimeoutError);
    expect((failure as Error).message).toBe(
      "Sensor has timed out; run duration of 6 seconds exceeds the specified timeout of 5.",
    );
    // Pokes at 0, 2, 4 and 6 seconds; the last is the first one past the timeout.
    expect(poke).toHaveBeenCalledTimes(4);
    expect(clock.sleeps).toEqual([2000, 2000, 2000]);
  });

  it("does not fail a sensor whose run is exactly at its timeout", async () => {
    const { run } = harness({ pokeInterval: 2, timeout: 4 });
    // Not done at 0, 2 and 4 seconds, the last exactly at the timeout, then done at 6.
    const poke = vi.fn(sequence<boolean>(false, false, false, true));
    expect(await run(poke)).toEqual({ kind: "done", value: undefined });
    expect(poke).toHaveBeenCalledTimes(4);
  });

  it("skips in place of failing a timeout under softFail", async () => {
    const { run } = harness({ pokeInterval: 2, timeout: 5, softFail: true });
    const failure = await run(() => false).catch((err: unknown) => err);
    expect(failure).toBeInstanceOf(SkipError);
    expect((failure as Error).message).toContain("Sensor has timed out");
  });

  it("fails a timeout under neverFail, as Python does", async () => {
    const { run } = harness({ pokeInterval: 2, timeout: 5, neverFail: true });
    await expect(run(() => false)).rejects.toBeInstanceOf(SensorTimeoutError);
  });

  it("fails after the first poke when timeout is 0 and the poke takes time", async () => {
    const { clock, run } = harness({ timeout: 0 });
    const poke = vi.fn(() => {
      clock.advance(10);
      return false;
    });
    await expect(run(poke)).rejects.toBeInstanceOf(SensorTimeoutError);
    expect(poke).toHaveBeenCalledTimes(1);
    expect(clock.sleeps).toEqual([]);
  });

  it("rejects with the signal's reason when the signal aborts before a sleep", async () => {
    const { run } = harness();
    const controller = new AbortController();
    const reason = new TaskTimeoutError(30);
    const poke = vi.fn(() => {
      controller.abort(reason);
      return false;
    });
    await expect(run(poke, controller.signal)).rejects.toBe(reason);
    expect(poke).toHaveBeenCalledTimes(1);
  });
});

describe("runPokeLoop in reschedule mode", () => {
  it("returns when to run again, one pokeInterval from now, without sleeping", async () => {
    const { clock, run, info } = harness({ mode: "reschedule", pokeInterval: 5 });

    const outcome = await run(() => false);

    expect(outcome).toEqual({ kind: "reschedule", at: new Date(START + 5000) });
    expect(clock.sleeps).toEqual([]);
    expect(info).not.toHaveBeenCalledWith("Success criteria met. Exiting.");
  });

  it("returns done when the poke is done", async () => {
    const { run } = harness({ mode: "reschedule" });
    expect(await run(() => ({ done: true, value: 7 }))).toEqual({ kind: "done", value: 7 });
  });

  it("measures the timeout from the first reschedule, not from this run", async () => {
    const tooOld = harness({ mode: "reschedule", timeout: 60 }, new Date(START - 100_000));
    const failure = await tooOld.run(() => false).catch((err: unknown) => err);
    expect(failure).toBeInstanceOf(SensorTimeoutError);
    expect((failure as Error).message).toContain("run duration of 100 seconds");

    const young = harness({ mode: "reschedule", timeout: 60 }, new Date(START - 10_000));
    expect(await young.run(() => false)).toMatchObject({ kind: "reschedule" });
  });

  it("skips a timeout under softFail", async () => {
    const { run } = harness(
      { mode: "reschedule", timeout: 60, softFail: true },
      new Date(START - 100_000),
    );
    await expect(run(() => false)).rejects.toBeInstanceOf(SkipError);
  });
});

describe("runPokeLoop when a poke throws", () => {
  const boom = new Error("boom");
  const timeouts: [string, () => Error][] = [
    ["SensorTimeoutError", () => new SensorTimeoutError("poke timed out")],
    ["TaskTimeoutError", () => new TaskTimeoutError(5)],
  ];

  it("fails with the error by default, even with softFail", async () => {
    await expect(harness().run(() => Promise.reject(boom))).rejects.toBe(boom);
    await expect(harness({ softFail: true }).run(() => Promise.reject(boom))).rejects.toBe(boom);
  });

  it("fails with an error a poke throws synchronously", async () => {
    await expect(
      harness().run(() => {
        throw boom;
      }),
    ).rejects.toBe(boom);
  });

  it("logs the error and pokes again under silentFail", async () => {
    const { run, error, clock } = harness({ silentFail: true });
    const poke = vi.fn(() => {
      if (poke.mock.calls.length < 3) throw new Error(`flaky ${poke.mock.calls.length}`);
      return { done: true, value: "ok" };
    });

    expect(await run(poke)).toEqual({ kind: "done", value: "ok" });
    expect(poke).toHaveBeenCalledTimes(3);
    expect(error).toHaveBeenCalledTimes(2);
    expect(error.mock.calls[0]?.[0]).toMatch(/^Sensor poke failed:\n.*flaky 1/s);
    expect(clock.sleeps).toEqual([2000, 2000]);
  });

  it("skips under neverFail", async () => {
    const failure = await harness({ neverFail: true })
      .run(() => Promise.reject(boom))
      .catch((err: unknown) => err);
    expect(failure).toBeInstanceOf(SkipError);
    expect((failure as Error).message).toBe("Skipping due to neverFail is set to true.");
  });

  it("rethrows a SkipError, whatever else is set", async () => {
    const skip = new SkipError("not today");
    for (const settings of [{}, { silentFail: true }, { neverFail: true }, { softFail: true }]) {
      await expect(harness(settings).run(() => Promise.reject(skip))).rejects.toBe(skip);
    }
  });

  it.each(timeouts)("fails with a %s a poke throws", async (_name, make) => {
    const error = make();
    await expect(harness().run(() => Promise.reject(error))).rejects.toBe(error);
    // silentFail only covers other errors.
    await expect(harness({ silentFail: true }).run(() => Promise.reject(error))).rejects.toBe(
      error,
    );
  });

  it.each(timeouts)("skips a %s a poke throws under softFail or neverFail", async (_name, make) => {
    const soft = await harness({ softFail: true })
      .run(() => Promise.reject(make()))
      .catch((err: unknown) => err);
    expect(soft).toBeInstanceOf(SkipError);
    expect((soft as Error).message).toBe("Skipping due to softFail is set to true.");

    const never = await harness({ neverFail: true })
      .run(() => Promise.reject(make()))
      .catch((err: unknown) => err);
    expect(never).toBeInstanceOf(SkipError);
    expect((never as Error).message).toBe("Skipping due to neverFail is set to true.");
  });
});

describe("runPokeLoop with a poke result it cannot read", () => {
  it.each<[string, unknown, string]>([
    ["undefined", undefined, "got undefined"],
    ["a number", 1, "got 1"],
    ["null", null, "got null"],
    ["an object without done", { value: 1 }, "got an object without done"],
    ["a done that is not a boolean", { done: "yes" }, "got an object without done"],
  ])("throws a TypeError for %s, even under silentFail", async (_name, result, got) => {
    const failure = await harness({ silentFail: true })
      .run(() => result as PokeResult<unknown>)
      .catch((err: unknown) => err);
    expect(failure).toBeInstanceOf(TypeError);
    expect((failure as Error).message).toBe(
      `poke of Dag "d" task "t" must return a boolean or { done, value }, ${got}`,
    );
  });
});

describe("runPokeLoop with the system clock", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  const systemInput = (
    settings: SensorSettings,
    poke: PokeLoopInput<unknown>["poke"],
    signal: AbortSignal,
  ): PokeLoopInput<unknown> => ({
    dagId: "d",
    taskId: "t",
    settings: settingsOf(settings),
    poke,
    firstRescheduleStart: null,
    signal,
    log: { info: () => undefined, error: () => undefined },
  });

  it("rejects with the signal's reason when the signal aborts during a sleep", async () => {
    const controller = new AbortController();
    const reason = new TaskTimeoutError(1);
    const loop = runPokeLoop(systemInput({ pokeInterval: 60 }, () => false, controller.signal));
    setTimeout(() => controller.abort(reason), 10);
    await expect(loop).rejects.toBe(reason);
  });

  it("rejects at once when the signal was aborted before the sleep", async () => {
    const controller = new AbortController();
    controller.abort(new Error("stopped"));
    await expect(
      runPokeLoop(systemInput({ pokeInterval: 60 }, () => false, controller.signal)),
    ).rejects.toThrow("stopped");
  });

  it("sleeps a wait longer than a timer can hold in steps", async () => {
    vi.useFakeTimers();
    const interval = 3_000_000; // seconds; 3e9 ms is past the 2^31 - 1 ms a timer holds
    const poke = vi.fn(sequence<boolean>(false, true));
    const loop = runPokeLoop(
      systemInput({ pokeInterval: interval, timeout: 1e12 }, poke, new AbortController().signal),
    );

    await vi.advanceTimersByTimeAsync(2 ** 31 - 1);
    expect(poke).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(interval * 1000 - (2 ** 31 - 1) - 1);
    expect(poke).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(await loop).toEqual({ kind: "done", value: undefined });
    expect(poke).toHaveBeenCalledTimes(2);
  });
});

describe("nextPokeInterval", () => {
  const input = (
    settings: SensorSettings,
    extra: Partial<Parameters<typeof nextPokeInterval>[0]> = {},
  ) => ({
    dagId: "d",
    taskId: "t",
    settings: settingsOf({ exponentialBackoff: true, ...settings }),
    startedAt: "S",
    runDuration: 0,
    pokeCount: 1,
    ...extra,
  });

  it("is pokeInterval without exponentialBackoff", () => {
    const flat = input({ exponentialBackoff: false, pokeInterval: 7 }, { pokeCount: 9 });
    expect(nextPokeInterval(flat)).toBe(7);
  });

  // Computed with Python's formula: min_backoff + int(sha1("d#t#S#<count>"), 16) % min_backoff.
  it.each([
    [10, 1, 6],
    [10, 3, 28],
  ])(
    "matches Python's value for pokeInterval %d at poke %d",
    (pokeInterval, pokeCount, expected) => {
      expect(nextPokeInterval(input({ pokeInterval }, { pokeCount }))).toBe(expected);
    },
  );

  it("matches Python's value for an ISO start", () => {
    const iso = input(
      { pokeInterval: 60, timeout: 1e6 },
      { pokeCount: 2, startedAt: "2026-12-15T10:00:00.000Z" },
    );
    expect(nextPokeInterval(iso)).toBe(117);
  });

  it("doubles the lower bound with each poke and adds a jitter below the lower bound", () => {
    for (let pokeCount = 1; pokeCount <= 8; pokeCount++) {
      const minBackoff = Math.max(Math.trunc(4 * 2 ** (pokeCount - 2)), 1);
      const interval = nextPokeInterval(input({ pokeInterval: 4, timeout: 1e6 }, { pokeCount }));
      expect(interval).toBeGreaterThanOrEqual(minBackoff);
      expect(interval).toBeLessThan(2 * minBackoff);
    }
  });

  it("waits at least a second", () => {
    for (let pokeCount = 1; pokeCount <= 4; pokeCount++) {
      expect(nextPokeInterval(input({ pokeInterval: 0 }, { pokeCount }))).toBeGreaterThanOrEqual(1);
    }
    expect(nextPokeInterval(input({ pokeInterval: 0.1 }, { pokeCount: 1 }))).toBeGreaterThanOrEqual(
      1,
    );
  });

  it("is capped by maxWait, and 0 sets no cap", () => {
    expect(nextPokeInterval(input({ pokeInterval: 10, maxWait: 3 }, { pokeCount: 6 }))).toBe(3);
    expect(
      nextPokeInterval(input({ pokeInterval: 10, maxWait: 0 }, { pokeCount: 6 })),
    ).toBeGreaterThan(3);
  });

  it("is capped by the time left before the timeout", () => {
    const interval = nextPokeInterval(
      input({ pokeInterval: 100, timeout: 50 }, { pokeCount: 5, runDuration: 42.9 }),
    );
    expect(interval).toBe(8);
  });

  it("never goes below zero", () => {
    expect(nextPokeInterval(input({ pokeInterval: 5, timeout: 10 }, { runDuration: 12 }))).toBe(0);
  });

  it("estimates the poke count from the elapsed time in reschedule mode", () => {
    const base = { pokeInterval: 4, timeout: 1e6, mode: "reschedule" } as const;
    // The first run has used no time, so it is the first poke: min_backoff 2, a wait in [2, 4).
    const first = nextPokeInterval(input(base, { runDuration: 0 }));
    expect(first).toBeGreaterThanOrEqual(2);
    expect(first).toBeLessThan(4);
    // After 30 seconds, the waits 2-3, 4-7, 8-15 and 16-31 have not all passed: at least the 4th poke.
    const later = nextPokeInterval(input(base, { runDuration: 30 }));
    expect(later).toBeGreaterThanOrEqual(16);
    // Poke mode counts the pokes it ran instead, whatever the time.
    const poke = nextPokeInterval(input({ ...base, mode: "poke" }, { runDuration: 30 }));
    expect(poke).toBeLessThan(4);
  });
});

describe("a run that ends in a reschedule", () => {
  it("backs off from the first reschedule date in reschedule mode", async () => {
    const first = new Date(START - 30_000);
    const { run } = harness(
      { mode: "reschedule", pokeInterval: 4, exponentialBackoff: true, timeout: 1e6 },
      first,
    );
    const outcome = (await run(() => false)) as Extract<
      PokeOutcome<unknown>,
      { kind: "reschedule" }
    >;
    expect(outcome.kind).toBe("reschedule");
    expect(outcome.at.getTime() - START).toBeGreaterThanOrEqual(16_000);
  });
});
