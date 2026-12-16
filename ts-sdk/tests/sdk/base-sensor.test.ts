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

import type { CoordinatorClient } from "../../src/coordinator/client.js";
import { createExecutionTimeout } from "../../src/coordinator/execution-timeout.js";
import { runLifecycle, type LifecycleHost } from "../../src/coordinator/lifecycle.js";
import type { LogChannel } from "../../src/coordinator/log-channel.js";
import type { StartupDetails } from "../../src/coordinator/protocol.js";
import { BaseSensor, bindSensorSettings, FunctionSensor } from "../../src/sdk/sensor.js";
import {
  resolveSensorSettings,
  type PokeResult,
  type SensorSettings,
} from "../../src/sdk/sensor-settings.js";
import { SkipError } from "../../src/sdk/skip.js";
import { getContext, type TaskContext } from "../../src/sdk/task.js";

const NOW = Date.parse("2026-12-15T10:00:00.000Z");

interface HostOptions {
  readonly shouldRetry?: boolean;
  readonly rescheduleCount?: number;
  readonly firstRescheduleStart?: Date | null;
  /** What `GetTaskRescheduleStartDate` answers. */
  readonly fetchedStart?: Date | null;
  readonly argBindings?: unknown[];
}

function makeHost(options: HostOptions = {}) {
  const setXCom = vi.fn(async () => undefined);
  const fetchFirstRescheduleStart = vi.fn(async () => options.fetchedStart ?? null);
  const stop = new AbortController();
  const timeout = createExecutionTimeout({}, stop.signal, async () => true);
  const ctx = { ti: { dagId: "d", taskId: "t" }, signal: timeout.signal } as TaskContext;
  const client = { setXCom, resolveArgBindings: vi.fn() } as unknown as CoordinatorClient;
  const logs = { info: vi.fn(), warning: vi.fn(), error: vi.fn() };
  const details = {
    ti: { id: "ti-1", task_id: "t" },
    ti_context: {
      should_retry: options.shouldRetry ?? false,
      ...(options.argBindings && { arg_bindings: options.argBindings }),
    },
  } as unknown as StartupDetails;
  const host: LifecycleHost = {
    details,
    scope: {
      ctx,
      client,
      sensor: {
        rescheduleCount: options.rescheduleCount ?? 0,
        firstRescheduleStart: options.firstRescheduleStart ?? null,
        fetchFirstRescheduleStart,
      },
      logs: logs as unknown as LogChannel,
    },
    client,
    logs: logs as unknown as LogChannel,
    timeout,
    doXcomPush: true,
  };
  return { host, setXCom, fetchFirstRescheduleStart, logs };
}

/** A sensor whose poke returns `results` in turn, then the last one for ever. */
class Scripted extends BaseSensor<{ n?: number }, string> {
  readonly calls: unknown[] = [];
  readonly hooks: string[] = [];
  private call = 0;

  constructor(
    private readonly results: PokeResult<string>[],
    private readonly defaults: SensorSettings = {},
  ) {
    super();
  }

  override settings(): SensorSettings {
    return this.defaults;
  }

  poke(args: { n?: number }): PokeResult<string> {
    this.calls.push({ args, taskId: getContext().ti.taskId });
    return this.results[Math.min(this.call++, this.results.length - 1)] as PokeResult<string>;
  }

  preExecute(): void {
    this.hooks.push("preExecute");
  }

  postExecute(): void {
    this.hooks.push("postExecute");
  }
}

describe("BaseSensor through the lifecycle runner", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
  });

  it("succeeds in poke mode and pushes the value once, after postExecute", async () => {
    const { host, setXCom } = makeHost();
    const sensor = new Scripted([false, { done: true, value: "ready" }], { pokeInterval: 0 });

    const outcome = await runLifecycle(host, sensor);

    expect(outcome).toMatchObject({ type: "SucceedTask" });
    expect(sensor.calls).toHaveLength(2);
    expect(sensor.hooks).toEqual(["preExecute", "postExecute"]);
    expect(setXCom).toHaveBeenCalledTimes(1);
    expect(setXCom).toHaveBeenCalledWith({ key: "return_value", value: "ready" });
  });

  it("writes the poke loop's records to the task log channel", async () => {
    const { host, logs } = makeHost();
    const sensor = new Scripted([false, true], { pokeInterval: 0 });

    await runLifecycle(host, sensor);

    const messages = logs.info.mock.calls
      .map(([message]) => message as string)
      .filter((message) => message !== "Operator step");
    expect(messages).toEqual([
      "Sensor not done, poking again in 0 seconds",
      "Success criteria met. Exiting.",
    ]);
    expect(logs.error).not.toHaveBeenCalled();
  });

  it("logs a poke error that silentFail swallows as an error record", async () => {
    const { host, logs } = makeHost();
    class Flaky extends BaseSensor {
      private calls = 0;

      override settings(): SensorSettings {
        return { pokeInterval: 0, silentFail: true };
      }

      poke(): boolean {
        if (this.calls++ === 0) throw new Error("backend down");
        return true;
      }
    }

    expect(await runLifecycle(host, new Flaky())).toMatchObject({ type: "SucceedTask" });
    expect(logs.error).toHaveBeenCalledWith(expect.stringContaining("backend down"));
  });

  it("pushes no XCom when the poke is done without a value", async () => {
    for (const result of [true, { done: true }, { done: true, value: undefined }]) {
      const { host, setXCom } = makeHost();
      const outcome = await runLifecycle(host, new Scripted([result]));
      expect(outcome).toMatchObject({ type: "SucceedTask" });
      expect(setXCom).not.toHaveBeenCalled();
    }
  });

  it("gives poke the task's bound arguments and runs it inside the task scope", async () => {
    const { host } = makeHost({ argBindings: [{ name: "n", kind: "literal", value: 3 }] });
    const sensor = new Scripted([true]);
    await runLifecycle(host, sensor);
    expect(sensor.calls).toEqual([{ args: { n: 3 }, taskId: "t" }]);
  });

  it("ends a reschedule-mode run that is not done with RescheduleTask, no postExecute and no XCom", async () => {
    vi.useFakeTimers({ now: NOW });
    const { host, setXCom } = makeHost();
    const sensor = new Scripted([false], { mode: "reschedule", pokeInterval: 5 });

    const outcome = await runLifecycle(host, sensor);

    expect(outcome).toEqual({
      type: "RescheduleTask",
      state: "up_for_reschedule",
      reschedule_date: new Date(NOW + 5000).toISOString(),
      end_date: new Date(NOW).toISOString(),
    });
    expect(sensor.hooks).toEqual(["preExecute"]);
    expect(setXCom).not.toHaveBeenCalled();
  });

  it("succeeds on a later run in reschedule mode with the value pushed", async () => {
    const { host, setXCom } = makeHost({
      rescheduleCount: 2,
      firstRescheduleStart: new Date(Date.now() - 60_000),
    });
    const sensor = new Scripted([{ done: true, value: "late" }], { mode: "reschedule" });

    expect(await runLifecycle(host, sensor)).toMatchObject({ type: "SucceedTask" });
    expect(setXCom).toHaveBeenCalledWith({ key: "return_value", value: "late" });
  });

  it("uses the settings bound to it in place of its own, and its own for the rest", async () => {
    vi.useFakeTimers({ now: NOW });
    const { host } = makeHost();
    const sensor = new Scripted([false], { mode: "reschedule", pokeInterval: 5, timeout: 99 });
    bindSensorSettings(
      sensor,
      resolveSensorSettings('Dag "d" task "t"', sensor.settings(), { pokeInterval: 30 }),
    );

    const outcome = await runLifecycle(host, sensor);

    expect(outcome).toMatchObject({ reschedule_date: new Date(NOW + 30_000).toISOString() });
  });

  it("fails a sensor whose own settings are invalid, naming the task", async () => {
    const { host } = makeHost();
    const outcome = await runLifecycle(host, new Scripted([true], { timeout: -1 }));
    expect(outcome).toEqual({
      type: "TaskState",
      state: "failed",
      end_date: expect.any(String) as string,
      error: 'Dag "d" task "t": timeout must be a non-negative number of seconds, got -1',
    });
    expect(host.logs.error).toHaveBeenCalledWith(
      "Task failed",
      expect.objectContaining({
        error: 'Dag "d" task "t": timeout must be a non-negative number of seconds, got -1',
      }),
    );
  });

  describe("the first reschedule date", () => {
    const reschedule: SensorSettings = { mode: "reschedule", pokeInterval: 5, timeout: 60 };

    it("is not asked for on a first run", async () => {
      const { host, fetchFirstRescheduleStart } = makeHost({ rescheduleCount: 0 });
      await runLifecycle(host, new Scripted([false], reschedule));
      expect(fetchFirstRescheduleStart).not.toHaveBeenCalled();
    });

    it("is not asked for when the run context has it", async () => {
      const { host, fetchFirstRescheduleStart } = makeHost({
        rescheduleCount: 1,
        firstRescheduleStart: new Date(Date.now() - 1000),
      });
      await runLifecycle(host, new Scripted([false], reschedule));
      expect(fetchFirstRescheduleStart).not.toHaveBeenCalled();
    });

    it("is not asked for in poke mode", async () => {
      const { host, fetchFirstRescheduleStart } = makeHost({ rescheduleCount: 1 });
      await runLifecycle(host, new Scripted([true]));
      expect(fetchFirstRescheduleStart).not.toHaveBeenCalled();
    });

    it("is asked for once from the supervisor when a rescheduled run's context lacks it", async () => {
      const { host, fetchFirstRescheduleStart } = makeHost({
        rescheduleCount: 3,
        fetchedStart: new Date(Date.now() - 120_000),
      });
      const sensor = new Scripted([false], reschedule);

      const outcome = await runLifecycle(host, sensor);

      expect(fetchFirstRescheduleStart).toHaveBeenCalledTimes(1);
      // 120 seconds since the first reschedule is past the 60-second timeout.
      expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("starts counting the timeout now, with a warning, when nobody has it", async () => {
      vi.useFakeTimers({ now: NOW });
      const { host, logs } = makeHost({ rescheduleCount: 3, fetchedStart: null });

      const outcome = await runLifecycle(host, new Scripted([false], reschedule));

      expect(outcome).toMatchObject({ type: "RescheduleTask" });
      expect(logs.warning).toHaveBeenCalledWith(expect.stringContaining('Dag "d" task "t"'));
    });
  });

  it("fails a timed-out sensor without a retry, though the task has retries left", async () => {
    const { host } = makeHost({
      shouldRetry: true,
      rescheduleCount: 1,
      firstRescheduleStart: new Date(Date.now() - 100_000),
    });
    const outcome = await runLifecycle(
      host,
      new Scripted([false], { mode: "reschedule", timeout: 60 }),
    );
    expect(outcome).toMatchObject({ type: "TaskState", state: "failed" });
    expect(host.logs.error).toHaveBeenCalledWith(
      "Sensor timed out",
      expect.objectContaining({ error: expect.stringContaining("Sensor has timed out") as string }),
    );
  });

  it("skips a timed-out sensor under softFail", async () => {
    const { host, setXCom } = makeHost({
      rescheduleCount: 1,
      firstRescheduleStart: new Date(Date.now() - 100_000),
    });
    const outcome = await runLifecycle(
      host,
      new Scripted([false], { mode: "reschedule", timeout: 60, softFail: true }),
    );
    expect(outcome).toMatchObject({ type: "TaskState", state: "skipped" });
    expect(setXCom).not.toHaveBeenCalled();
  });

  it("hands a sensor whose poke throws back for retry, as any task is", async () => {
    const { host, setXCom } = makeHost({ shouldRetry: true });
    class Broken extends BaseSensor {
      poke(): boolean {
        throw new Error("backend down");
      }
    }
    const outcome = await runLifecycle(host, new Broken());
    expect(outcome).toMatchObject({ type: "RetryTask" });
    expect(outcome).not.toHaveProperty("retry_reason");
    expect(setXCom).not.toHaveBeenCalled();
  });

  it("skips a sensor whose poke throws SkipError", async () => {
    const { host } = makeHost();
    class Skipping extends BaseSensor {
      poke(): boolean {
        throw new SkipError("nothing to wait for");
      }
    }
    expect(await runLifecycle(host, new Skipping())).toMatchObject({
      type: "TaskState",
      state: "skipped",
    });
  });

  it("stops sleeping when the task is stopped", async () => {
    const { host } = makeHost();
    const stop = new AbortController();
    const timeout = createExecutionTimeout({}, stop.signal, async () => true);
    const stopped: LifecycleHost = {
      ...host,
      timeout,
      scope: { ...host.scope, ctx: { ...host.scope.ctx, signal: timeout.signal } },
    };
    const sensor = new Scripted([false], { pokeInterval: 60 });
    const running = runLifecycle(stopped, sensor);
    setTimeout(() => stop.abort(new Error("terminated")), 10);
    expect(await running).toMatchObject({ type: "TaskState", state: "failed" });
    expect(sensor.calls).toHaveLength(1);
  });
});

describe("FunctionSensor", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("pokes with the function and the task's arguments", async () => {
    const { host, setXCom } = makeHost({
      argBindings: [{ name: "path", kind: "literal", value: "/in" }],
    });
    const poke = vi.fn(async ({ path }: { path: string }) => ({ done: true, value: `${path}!` }));

    const outcome = await runLifecycle(host, new FunctionSensor(poke));

    expect(outcome).toMatchObject({ type: "SucceedTask" });
    expect(poke).toHaveBeenCalledWith({ path: "/in" });
    expect(setXCom).toHaveBeenCalledWith({ key: "return_value", value: "/in!" });
  });

  it("binds the argument names that withArgNames gave the function", async () => {
    const { host } = makeHost({
      argBindings: [{ name: "bucket_name", kind: "literal", value: "b" }],
    });
    // Done only if `bucket` reads the call's `bucket_name`.
    const poke = vi.fn(({ bucket }: { bucket: string }) => bucket === "b");

    const outcome = await runLifecycle(host, new FunctionSensor(poke), {
      argNames: new Map([["bucket", "bucket_name"]]),
    });

    expect(outcome).toMatchObject({ type: "SucceedTask" });
  });
});
