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

// The task-handler call surface: what a task handler sees while it runs.
//
// Everything the SDK supplies comes from a getter rather than a parameter, so
// nothing it injects shares a namespace with an author's arguments.

import { AsyncLocalStorage } from "node:async_hooks";

import type { LogChannel } from "../coordinator/log-channel.js";
import type { AssetLike } from "./assets.js";
import type { JsonValue, TriggeringAssetEvent } from "./client-types.js";
import type { TaskClient } from "./client.js";
import type { LoopContext } from "./loop.js";
import type { OutletEventAccessor } from "./outlet-events.js";

/** How a Dag run was created, as `DagRun.runType` names it. */
export type DagRunType =
  | "backfill"
  | "scheduled"
  | "manual"
  | "operator_triggered"
  | "asset_triggered"
  | "asset_materialization";

/** The Dag run that the current task instance belongs to. */
export interface DagRun<TConf = Readonly<Record<string, JsonValue>>> {
  /** Identifier of the Dag being run. */
  readonly dagId: string;
  /** Identifier of the Dag run. */
  readonly runId: string;
  /** Logical date of the Dag run, or `null` when the run has none. */
  readonly logicalDate: Date | null;
  /** Start of the Dag run data interval, or `null` when the run has none. */
  readonly dataIntervalStart: Date | null;
  /** End of the Dag run data interval, or `null` when the run has none. */
  readonly dataIntervalEnd: Date | null;
  /** Earliest time the Dag run can start, set even when the run has no logical date. */
  readonly runAfter: Date;
  /** How the Dag run was created, such as `"scheduled"` or `"manual"`. */
  readonly runType: DagRunType;
  /** `conf` of the Dag run, or `{}` when the run has none. */
  readonly conf: TConf;
  /** When the Dag run started, or `null` when it has not started. */
  readonly startDate: Date | null;
  /** How many times the Dag run has been cleared, 0 for a run that never was. */
  readonly clearNumber: number;
  /** Partition key of the Dag run, or `null` when the run is not partitioned. */
  readonly partitionKey: string | null;
  /** Partition date of the Dag run, or `null` when the run has none. */
  readonly partitionDate: Date | null;
  /** Name of the user who triggered the Dag run, or `null` when no user did. */
  readonly triggeringUserName: string | null;
  /**
   * Note of the Dag run as the task started, or `null` when it has none. It is not updated
   * afterwards, so it does not show a note set since, including one the task sets through
   * {@link TaskClient.setDagRunNote}.
   */
  readonly note: string | null;
}

/** The task instance that is running, with the Dag run it belongs to. */
export interface TaskInstance<TConf = Readonly<Record<string, JsonValue>>> {
  /** Task ID for this handler invocation, including any TaskGroup prefix. */
  readonly taskId: string;
  /** -1 for non-mapped tasks, 0..N-1 for mapped instances. */
  readonly mapIndex: number;
  /**
   * How many instances the mapped task this one belongs to has, for "instance 3 of 10", or `null`
   * for a task that is not mapped. Inside a loop it counts the instances of the current iteration.
   * It is the count when the instance started, so it does not change if the expansion does.
   */
  readonly expandedTiCount: number | null;
  /** Airflow try number for the current task attempt. */
  readonly tryNumber: number;
  /** How many times the task instance has asked Airflow to run it again with a reschedule, 0 on its first run. */
  readonly taskRescheduleCount: number;
  /**
   * Retries the task instance allows, so its last try is `maxTries + 1`.
   * Clearing the task raises it.
   */
  readonly maxTries: number;
  /** When the task instance started. A resumed deferred task keeps its first start. */
  readonly startDate: Date;
  /** The Dag run that this task instance belongs to. */
  readonly dagRun: DagRun<TConf>;
  /**
   * The task's params, resolved: the Dag's params with the task's own on top, then the Dag run's
   * `conf` when `[core] dag_run_conf_overrides_params` is on. A param that is invalid, or is required
   * and has no value, fails the task before it starts. {@link getParams} reads the same object typed.
   */
  readonly params: Readonly<Record<string, JsonValue>>;
  /** Shortcut for `dagRun.dagId`. */
  readonly dagId: string;
  /** Shortcut for `dagRun.runId`. */
  readonly runId: string;
}

/**
 * Runtime metadata for the current task invocation.
 *
 * The context and everything in it is read-only. Each value is held once:
 * `dagRun` is the same object as `ti.dagRun`, and `ti.dagId` and `ti.runId`
 * read from it.
 */
export interface TaskContext<TConf = Readonly<Record<string, JsonValue>>> {
  /** The task instance that is running. */
  readonly ti: TaskInstance<TConf>;
  /** Shortcut for `ti.dagRun`. */
  readonly dagRun: DagRun<TConf>;
  /**
   * AbortSignal that fires when Airflow terminates the task subprocess
   * with SIGTERM or SIGINT, or when the task's `executionTimeout` passes.
   *
   * Pass this signal to `fetch()`, timers, or any other API that accepts an
   * abort signal for cooperative cancellation and cleanup. On a timeout its
   * `reason` is a {@link TaskTimeoutError}.
   */
  readonly signal: AbortSignal;
  /**
   * The accessor that records the asset events of an outlet of this task: an asset, a reference to
   * one, or an alias.
   *
   * ```ts
   * getContext().outletEvents(orders).setExtra({ rows: 42 });
   * ```
   *
   * In a stub TaskHandler the outlets are those of the `@task.stub` in the Python Dag.
   *
   * @throws when `asset` is not among the task's `outlets`, or is a reference that points at no asset.
   */
  outletEvents(asset: AssetLike): OutletEventAccessor;
  /**
   * The asset events that caused this Dag run, for an asset, a reference to one, or an alias
   * they came through. Any asset works, not only one of the task's `inlets`, so a task can read
   * the events of an asset its Dag is scheduled on. An asset with no events gives `[]`.
   *
   * ```ts
   * const why = getContext().triggeringAssetEvents(orders);
   * ```
   *
   * @throws when `asset` is a reference that the task declares and that points at no asset.
   */
  triggeringAssetEvents(asset: AssetLike): readonly TriggeringAssetEvent[];
}

/**
 * The task ran past its `executionTimeout`.
 *
 * It is the `reason` of `getContext().signal` at the timeout, so work given
 * the signal rejects with it. The task then has until Airflow sends SIGTERM,
 * `killed_task_cleanup_time` after the timeout, to clean up before it fails,
 * and retries if it has retries.
 */
export class TaskTimeoutError extends Error {
  constructor(public readonly timeoutSeconds: number) {
    super(
      timeoutSeconds < 0
        ? `Task not run: its execution timeout is negative (${timeoutSeconds} seconds)`
        : `Task timed out after ${timeoutSeconds} seconds`,
    );
    this.name = "TaskTimeoutError";
  }
}

/** Internal: what a sensor reads of the reschedules of the task instance it runs in. */
export interface SensorRunState {
  /** How many times the task instance has been rescheduled. */
  readonly rescheduleCount: number;
  /** When it was first rescheduled, as Airflow sent it with the run context, or `null` when it was not. */
  readonly firstRescheduleStart: Date | null;
  /** Ask Airflow for that date, for a run whose context did not carry it. `null` when it never was. */
  fetchFirstRescheduleStart(): Promise<Date | null>;
}

/** What the runtime puts in scope for the duration of one handler call. */
export interface TaskScope {
  readonly ctx: TaskContext;
  readonly client: TaskClient;
  /** Reads the loop the task is in; absent for a task outside any loop. */
  readonly loop?: () => Promise<LoopContext>;
  /** Set for every task the runtime runs; a sensor reads it through {@link getSensorRunState}. */
  readonly sensor?: SensorRunState;
  /** Set for every task the runtime runs; the SDK writes its own task log records through it. */
  readonly logs?: LogChannel;
}

// Keyed on a global symbol, as the serve latch is: two resolved copies of the
// package would otherwise hold one storage each, and a handler reaching for
// `getClient()` through the copy that is not running the task would find
// nothing in scope.
const SCOPE_STORAGE = Symbol.for("airflow.ts-sdk.task-scope");

function scopeStorage(): AsyncLocalStorage<TaskScope> {
  const holder = globalThis as unknown as Record<symbol, AsyncLocalStorage<TaskScope> | undefined>;
  return (holder[SCOPE_STORAGE] ??= new AsyncLocalStorage<TaskScope>());
}

// What the runtime puts in scope for a callback that runs outside a task's own run. It has a client
// and no task, so `getContext()` and the other task readers throw there.
const CALLBACK_STORAGE = Symbol.for("airflow.ts-sdk.callback-scope");

function callbackStorage(): AsyncLocalStorage<TaskClient> {
  const holder = globalThis as unknown as Record<symbol, AsyncLocalStorage<TaskClient> | undefined>;
  return (holder[CALLBACK_STORAGE] ??= new AsyncLocalStorage<TaskClient>());
}

/**
 * Internal: call `fn` with `client` as what `getClient()` returns, as the runtime does for a callback
 * that has no task. Not re-exported from the package root.
 */
export function runInCallbackScope<T>(client: TaskClient, fn: () => T): T {
  return callbackStorage().run(client, fn);
}

/**
 * Internal: call `fn` with `scope` in place, as the runtime does per task.
 *
 * `AsyncLocalStorage` carries the store across every `await` and into every
 * promise created inside `fn`, so a handler's helpers see it without being
 * passed anything. Not re-exported from the package root: a handler reads the
 * scope, it does not install one.
 */
export function runInTaskScope<T>(scope: TaskScope, fn: () => T): T {
  return scopeStorage().run(scope, fn);
}

type ScopeAccessor =
  "getContext" | "getClient" | "getLoop" | "getParams" | "getSensorRunState" | "getTaskLogs";

/** Internal: the scope of the running task, or a throw naming `accessor` outside one. */
export function getTaskScope(accessor: ScopeAccessor): TaskScope {
  const scope = scopeStorage().getStore();
  if (!scope) {
    if (callbackStorage().getStore() !== undefined) {
      throw new Error(
        `${accessor}() is not available in a callback that runs outside a task's own run. ` +
          "Read the CallbackContext the callback is given",
      );
    }
    throw new Error(
      `${accessor}() is only available inside a task handler. ` +
        "The scope is in place only for the duration of the handler call, so " +
        "this ran either at module top level or in work that outlived it.",
    );
  }
  return scope;
}

/** Internal: the reschedule state of the running task. Throws outside a task run. */
export function getSensorRunState(): SensorRunState {
  const { sensor } = getTaskScope("getSensorRunState");
  if (!sensor) throw new Error("getSensorRunState() found no reschedule state in the task scope");
  return sensor;
}

/** Internal: the task log channel of the running task. Throws outside a task run. */
export function getTaskLogs(): LogChannel {
  const { logs } = getTaskScope("getTaskLogs");
  if (!logs) throw new Error("getTaskLogs() found no log channel in the task scope");
  return logs;
}

/** Internal: the abort signal of the running task, or `undefined` outside a task handler. */
export function findTaskSignal(): AbortSignal | undefined {
  return scopeStorage().getStore()?.ctx.signal;
}

/**
 * Runtime metadata for the task currently running.
 *
 * ```ts
 * async function transform() {
 *   throw new Error(`task ${getContext().ti.taskId} has nothing to transform`);
 * }
 * ```
 *
 * The generic `TConf` lets callers narrow `dagRun.conf` when the shape is known:
 *
 * ```ts
 * const { conf } = getContext<{ date: string }>().dagRun;
 * // conf is { date: string }
 * ```
 *
 * @throws when called outside a task handler.
 */
export function getContext<TConf = DagRun["conf"]>(): TaskContext<TConf> {
  return getTaskScope("getContext").ctx as TaskContext<TConf>;
}

/**
 * The resolved params of the task currently running, typed as `TParams`.
 *
 * It returns `getContext().ti.params`, so the type is a cast, as it is for `getContext<TConf>()`.
 *
 * ```ts
 * interface ReportParams {
 *   region: "us" | "eu";
 *   days: number;
 * }
 *
 * async function report() {
 *   const { region, days } = getParams<ReportParams>();
 * }
 * ```
 *
 * @throws when called outside a task handler.
 */
export function getParams<TParams extends object = Readonly<Record<string, JsonValue>>>(): TParams {
  return getTaskScope("getParams").ctx.ti.params as TParams;
}

/**
 * Client for reading and writing Airflow task-time data for the task currently
 * running.
 *
 * ```ts
 * async function transform() {
 *   const client = getClient();
 *   return await client.getXCom<number>({ taskId: "extract" });
 * }
 * ```
 *
 * Work that outlives the handler is the one gap. Async context propagates into
 * a promise created inside the handler, so one it never awaits still resolves,
 * but it runs after the task's terminal state has been reported and writes to
 * a finished task. Await everything a handler starts.
 *
 * A callback gets the same client. One that Airflow runs for a Dag, an interrupted task or a missed
 * deadline has no task instance to write for, so it can read Variables, Connections and XComs, and
 * any other call throws {@link Exceptions!CallbackClientError | CallbackClientError}.
 *
 * @throws when called outside a task handler or a callback.
 */
export function getClient(): TaskClient {
  return callbackStorage().getStore() ?? getTaskScope("getClient").client;
}

/**
 * Function signature for a TypeScript task handler.
 *
 * `TArgs` describes what the Dag's call site passes. {@link getContext} and
 * {@link getClient} reach the runtime from inside the call, so neither is a
 * parameter.
 *
 * ```ts
 * interface TransformArgs {
 *   regionCode: string;
 *   threshold: number;
 * }
 *
 * async function transform({ regionCode, threshold }: TransformArgs) {
 *   // ...
 * }
 * ```
 *
 * A handler that takes no arguments declares no parameter.
 *
 * Return values other than `undefined` and `null` are automatically pushed to XCom under the
 * `"return_value"` key, matching Python `@task` behavior.
 */
export type TaskFunction<TArgs = void, TReturn = unknown> = (
  args: TArgs,
) => TReturn | Promise<TReturn>;
