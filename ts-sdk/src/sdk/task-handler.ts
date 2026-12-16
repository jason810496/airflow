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

// The mixed-language authoring surface: a TypeScript function bound to the
// Python-owned task it implements.

import { brand, hasBrand } from "./brand.js";
import {
  resolveSensorSettings,
  type PokeFunction,
  type ResolvedSensorSettings,
  type SensorSettings,
} from "./sensor-settings.js";
import type { TaskFunction } from "./task.js";

// Assigned inside TaskHandler's static block, as Dag does for its tasks.
let functionOf: (handler: TaskHandler<never, unknown>) => TaskFunction;
let sensorOf: (handler: TaskHandler<never, unknown>) => ResolvedSensorSettings | undefined;

/** Internal: whether `value` is a TaskHandler built by any copy of this package. */
export function isTaskHandler(value: unknown): value is TaskHandler<never, unknown> {
  return hasBrand(value, "TaskHandler");
}

function requireId(label: string, value: string): string {
  // Typed as string, so plain JavaScript is what these catch, along with the
  // empty string, which types cannot rule out and which no Airflow id can be.
  const candidate: unknown = value;
  if (typeof candidate !== "string" || candidate.length === 0) {
    throw new Error(`${label} for a task handler must be a non-empty string`);
  }
  return value;
}

/**
 * A TypeScript function bound to the Python-owned task it implements.
 *
 * A mixed-language Dag declares its structure in Python, with a `@task.stub`
 * per task routed to the Node coordinator. TypeScript supplies the task bodies
 * and nothing else: no dag_id of its own, no schedule, no task order.
 *
 * ```ts
 * const bundle = new Bundle();
 * bundle.register(new TaskHandler("etl", "transform", transform));
 * await bundle.serve();
 * ```
 *
 * `dagId` must match the Python Dag's `dag_id` and `taskId` a `@task.stub` in
 * it, including any TaskGroup prefix. Both are written out: nothing is derived
 * from the handler's function name, which the build step is free to rename.
 *
 * The assets of the task are the `inlets` and `outlets` of its `@task.stub`, mapped or not. A
 * handler names one with an asset or a reference, by name or by URI, and uses `outletEvents`,
 * `inletEvents`, `triggeringAssetEvents` and `assetStateStore` as the task of a Dag definition does.
 *
 * ```ts
 * bundle.register(
 *   new TaskHandler("etl", "load", async () => {
 *     getContext().outletEvents(Asset.ref({ name: "orders" })).setExtra({ rows: 42 });
 *   }),
 * );
 * ```
 *
 * A handler takes no retry policy. The Python Dag owns the task, and `@task.stub` cannot declare
 * one.
 *
 * Identity and a body, and no more. A handler has no factory to call, so wiring
 * one the way a natively declared task is wired is a compile error rather than
 * a runtime throw. For a native Dag, use {@link Dag} instead.
 */
export class TaskHandler<TArgs = void, TReturn = unknown> {
  /** Identifier of the Python Dag this task belongs to. */
  readonly dagId: string;
  /** Airflow task ID this handler implements, including any TaskGroup prefix. */
  readonly taskId: string;
  readonly #handler: TaskFunction<TArgs, TReturn>;
  // Set by `TaskHandler.sensor`: the handler is then a poke function, run by the poke loop.
  #sensor: ResolvedSensorSettings | undefined;

  static {
    functionOf = (handler) => handler.#handler as TaskFunction;
    sensorOf = (handler) => handler.#sensor;
  }

  constructor(
    dagId: string,
    taskId: string,
    handler: TaskFunction<TArgs, TReturn>,
    ...unexpected: never[]
  ) {
    if (unexpected.length > 0) {
      throw new Error(
        "A TaskHandler takes no retry policy or other options. The Python Dag owns the task, " +
          "and a @task.stub task cannot declare a retry policy",
      );
    }
    this.dagId = requireId("dagId", dagId);
    this.taskId = requireId("taskId", taskId);
    if (typeof handler !== "function") {
      throw new Error(`handler for Dag "${dagId}" task "${taskId}" must be a function`);
    }
    brand(this, "TaskHandler");
    this.#handler = handler;
  }

  /**
   * A handler for a `@task.stub` that is a sensor: `poke` is called until it reports done, as the
   * poke loop of a Python sensor does. `settings` are the sensor's settings, such as
   * `{ mode: "reschedule", pokeInterval: 300 }`, and Airflow's `[sensors] default_timeout` applies
   * when there is no `timeout`. A bundle registers it like any other handler.
   *
   * ```ts
   * bundle.register(
   *   TaskHandler.sensor("reports", "wait_for_file", fileExists, {
   *     mode: "reschedule",
   *     pokeInterval: 300,
   *   }),
   * );
   * ```
   *
   * The Python Dag owns the task, so retries and the rest of its options are set there.
   */
  static sensor<TArgs = void, TValue = unknown>(
    dagId: string,
    taskId: string,
    poke: PokeFunction<TArgs, TValue>,
    settings?: SensorSettings,
  ): TaskHandler<TArgs, TValue | undefined> {
    requireId("dagId", dagId);
    requireId("taskId", taskId);
    if (typeof poke !== "function") {
      throw new Error(`poke for Dag "${dagId}" task "${taskId}" must be a function`);
    }
    const resolved = resolveSensorSettings(`Dag "${dagId}" task "${taskId}"`, settings);
    // A poke function is what the handler holds, and the runtime reads the settings to run it as one.
    const handler = new TaskHandler<TArgs, TValue | undefined>(
      dagId,
      taskId,
      poke as TaskFunction<TArgs, TValue | undefined>,
    );
    handler.#sensor = resolved;
    return handler;
  }
}

/**
 * Internal: the function a TaskHandler carries, for bundle dispatch.
 *
 * Not re-exported from the package root, and the package `"exports"` map blocks
 * deep imports, so this is unreachable from outside the SDK. The field is
 * private for the same reason `TaskRef` does not expose its handler: what a
 * handler binds is identity, and reaching the body is the runtime's business.
 */
export function getTaskHandlerFunction(handler: TaskHandler<never, unknown>): TaskFunction {
  return functionOf(handler);
}

/** Internal: the settings of a sensor handler, or `undefined` for a handler that is not a sensor. */
export function getTaskHandlerSensor(
  handler: TaskHandler<never, unknown>,
): ResolvedSensorSettings | undefined {
  return sensorOf(handler);
}
