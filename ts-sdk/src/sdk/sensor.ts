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

import type { LogChannel } from "../coordinator/log-channel.js";
import { BaseOperator } from "./base-operator.js";
import { runPokeLoop } from "./sensor-loop.js";
import {
  resolveSensorSettings,
  type PokeFunction,
  type PokeResult,
  type ResolvedSensorSettings,
  type SensorSettings,
} from "./sensor-settings.js";
import { RescheduleSignal } from "./signals.js";
import { getContext, getSensorRunState, getTaskLogs } from "./task.js";

// The settings the Dag or the bundle resolved for a sensor, which win over `settings()`. A map
// keeps them off the class an author extends.
const BOUND_SETTINGS = new WeakMap<object, ResolvedSensorSettings>();

/**
 * A sensor written as a class, the counterpart of a Python `BaseSensorOperator` subclass. It waits
 * until `poke` says it is done.
 *
 * ```ts
 * class ReportReady extends BaseSensor<void, string> {
 *   override settings(): SensorSettings {
 *     return { mode: "reschedule", pokeInterval: 300 };
 *   }
 *
 *   async poke(): Promise<PokeResult<string>> {
 *     const path = await getClient().getVariableOrThrow("report_path");
 *     return (await exists(path)) ? { done: true, value: path } : false;
 *   }
 * }
 * ```
 *
 * In `poke` mode the sensor sleeps between pokes. In `reschedule` mode a poke that is not done ends
 * the run and Airflow runs the task again after `pokeInterval`, in a new process, so the sensor
 * keeps nothing in memory between pokes. The `timeout` counts from the first run in both modes.
 *
 * A sensor that times out fails without a retry, or is skipped with `softFail`. An error a poke
 * throws fails the task, unless `silentFail` or `neverFail` handles it. A poke may throw
 * {@link SkipError} to skip the task.
 */
export abstract class BaseSensor<TArgs = void, TValue = unknown> extends BaseOperator<
  TArgs,
  TValue | undefined
> {
  /**
   * Check the condition. Read the context with `getContext()` and the client with `getClient()`.
   * `true`, or `{ done: true, value }`, ends the sensor, and a `value` other than `undefined` or
   * `null` is pushed as the `return_value` XCom.
   */
  abstract poke(args: TArgs): PokeResult<TValue> | Promise<PokeResult<TValue>>;

  /** The defaults of this sensor. The options of the task override them. */
  settings(): SensorSettings {
    return {};
  }

  /** The poke loop. Subclasses do not override it. */
  async execute(args: TArgs): Promise<TValue | undefined> {
    const { ti, signal } = getContext();
    const logs = getTaskLogs();
    const label = `Dag "${ti.dagId}" task "${ti.taskId}"`;
    const settings = BOUND_SETTINGS.get(this) ?? resolveSensorSettings(label, this.settings());
    const outcome = await runPokeLoop<TValue>({
      dagId: ti.dagId,
      taskId: ti.taskId,
      settings,
      poke: () => this.poke(args),
      firstRescheduleStart:
        settings.mode === "reschedule" ? await firstRescheduleStart(label, logs) : null,
      signal,
      log: {
        info: (message) => logs.info(message),
        error: (message) => logs.error(message),
      },
    });
    if (outcome.kind === "reschedule") throw new RescheduleSignal(outcome.at);
    return outcome.value;
  }
}

// When the task was first rescheduled, which starts the clock of `timeout`. A first run has none.
async function firstRescheduleStart(label: string, logs: LogChannel): Promise<Date | null> {
  const state = getSensorRunState();
  if (state.rescheduleCount === 0) return null;
  const start = state.firstRescheduleStart ?? (await state.fetchFirstRescheduleStart());
  if (start === null) {
    logs.warning(
      `Airflow has no first reschedule date for ${label}; counting its timeout from now`,
    );
  }
  return start;
}

/** Internal: give a sensor the settings the Dag or bundle resolved, in place of its `settings()`. */
export function bindSensorSettings(
  sensor: BaseSensor<never, unknown>,
  settings: ResolvedSensorSettings,
): void {
  BOUND_SETTINGS.set(sensor, settings);
}

/** Internal: a sensor made from a poke function, as `dag.sensor` and `TaskHandler.sensor` make one. */
export class FunctionSensor<TArgs, TValue> extends BaseSensor<TArgs, TValue> {
  constructor(private readonly fn: PokeFunction<TArgs, TValue>) {
    super();
  }

  poke(args: TArgs): PokeResult<TValue> | Promise<PokeResult<TValue>> {
    return this.fn(args);
  }
}
