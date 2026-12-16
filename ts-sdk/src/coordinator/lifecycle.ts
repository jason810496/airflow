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

// The one runner of a task's lifecycle. A task function and a stub TaskHandler function run as a
// `TaskOperator`, so every task goes through the same steps, in Python's order:
//
//     bind -> render? -> preExecute? -> execute (under execution_timeout) -> postExecute? -> push return_value
//
// An operator class's template fields render once the arguments are bound, through the supervisor's
// Python sidecar, so `preExecute` already sees the rendered values. An error in `render`,
// `preExecute`, `execute` or `postExecute` fails the task, or hands it back for retry, and pushes
// no XCom. A `SkipError` skips the task instead, and a `RescheduleSignal` ends the run so Airflow runs
// the task again later, with no `postExecute` and no XCom. A result of `undefined` or `null` is not
// pushed, as Python does not push `None`.
//
// A task that starts with a `next_method` fails before any step runs, without retry: only a
// deferral sets one, and no task function or operator class here defers or resumes.
//
// When the task's signal aborts, because Airflow stops the task or its timeout passes, `onKill` runs
// once beside whichever step is running, and the runner returns only after it settles.

import { foldArgName, resolveArgs, type BoundArgs } from "./arg-binding.js";
import { XCOM_RETURN_KEY, type CoordinatorClient } from "./client.js";
import type { ExecutionTimeout } from "./execution-timeout.js";
import type { LogChannel } from "./log-channel.js";
import { ArgBindingFailure, type MappedTask } from "./mapped-args.js";
import type { TaskAssetsState } from "./assets.js";
import { decodeProviderKwargs, readDateTime, type ProviderKwargs } from "./provider-args.js";
import type {
  RuntimeRescheduleTask,
  RuntimeRetryTask,
  RuntimeSucceedTask,
  RuntimeTaskState,
  StartupDetails,
} from "./protocol.js";
import type { LoopDecisionPayload } from "../generated/supervisor.js";
import { BaseOperator } from "../sdk/base-operator.js";
import type { JsonValue } from "../sdk/client-types.js";
import { isPlainRecord } from "../sdk/dag.js";
import { errorMessage, errorStack } from "../sdk/error-message.js";
import type { OperatorParams } from "../sdk/operator.js";
import { RescheduleSignal, SensorTimeoutError } from "../sdk/signals.js";
import { SkipError } from "../sdk/skip.js";
import {
  runInTaskScope,
  TaskTimeoutError,
  type TaskFunction,
  type TaskScope,
} from "../sdk/task.js";

/** Adapts a task function, or the function of a stub TaskHandler, to the operator shape. */
export class TaskOperator<TArgs, TResult> extends BaseOperator<TArgs, TResult> {
  constructor(private readonly fn: TaskFunction<TArgs, TResult>) {
    super();
  }

  execute(args: TArgs): TResult | Promise<TResult> {
    return this.fn(args);
  }
}

/** What the runner needs from the task run, built by `handleTask`. */
export interface LifecycleHost {
  readonly details: StartupDetails;
  /** Where the author's code runs; it holds `getContext()` and `getClient()`. */
  readonly scope: TaskScope;
  readonly client: CoordinatorClient;
  readonly logs: LogChannel;
  readonly timeout: ExecutionTimeout;
  /** Whether the result is pushed as `return_value`. */
  readonly doXcomPush: boolean;
  /** Set for a mapped instance of a Dag definition's task, whose arguments the sidecar resolves. */
  readonly mapped?: MappedTask;
  /** The assets the task emits events for. Without it the task reports no outlets. */
  readonly assets?: TaskAssetsState;
}

export interface LifecycleOptions {
  /** The renames of `withArgNames`, which beat folding when arguments are bound. */
  readonly argNames?: ReadonlyMap<string, string>;
  /**
   * The arguments of an operator class. Its hooks get an object of these, by TypeScript name, and
   * a required one the call did not pass fails the task before `preExecute`.
   */
  readonly params?: OperatorParams;
  /**
   * Python names of the arguments of `params` to render as templates before `preExecute`. Only an
   * argument the call passed as a value renders: an upstream task's output is pulled as it is.
   */
  readonly templateFields?: readonly string[];
  /**
   * The arguments of a provider operator, named the way Python names them. They are bound in place
   * of `ti_context.arg_bindings`, and `params` says which argument of `params` each name is.
   */
  readonly provider?: ProviderKwargs;
}

type LifecycleStep =
  "bind" | "render" | "preExecute" | "execute" | "postExecute" | "push" | "onKill";

const NO_ARG_NAMES: ReadonlyMap<string, string> = new Map();

/** A task's `SucceedTask` response. Every success the runtime reports is built here. */
export function buildSucceedTask({
  loopDecision,
  assets,
}: {
  readonly loopDecision?: LoopDecisionPayload | undefined;
  readonly assets?: TaskAssetsState | undefined;
} = {}): RuntimeSucceedTask {
  // The Execution API's TISuccessStatePayload validator rejects null for `task_outlets` and
  // `outlet_events`, so a task without assets sends empty lists.
  const { task_outlets, outlet_events } = assets?.report() ?? {
    task_outlets: [],
    outlet_events: [],
  };
  return {
    type: "SucceedTask",
    end_date: new Date().toISOString(),
    task_outlets,
    outlet_events,
    ...(loopDecision !== undefined && { loop_decision: loopDecision }),
  };
}

type LifecycleOutcome =
  RuntimeSucceedTask | RuntimeRetryTask | RuntimeTaskState | RuntimeRescheduleTask;

/** The response that ends a task as skipped, which pushes no XCom. */
function buildSkippedTask(): RuntimeTaskState {
  return { type: "TaskState", state: "skipped", end_date: new Date().toISOString() };
}

/** The response that ends the run and has Airflow run the task again at `date`. */
export function buildRescheduleTask(date: Date): RuntimeRescheduleTask {
  return {
    type: "RescheduleTask",
    state: "up_for_reschedule",
    reschedule_date: date.toISOString(),
    end_date: new Date().toISOString(),
  };
}

function runStep<T>(
  host: LifecycleHost,
  name: LifecycleStep,
  work: () => T,
  fields: Record<string, unknown> = {},
): T {
  host.logs.info("Operator step", { task_id: host.details.ti.task_id, step: name, ...fields });
  return runInTaskScope(host.scope, work);
}

/**
 * Run `operator` through the lifecycle and return what to report to the supervisor.
 *
 * Only `execute` runs under the task's `execution_timeout`, as in Python. Each step runs inside the
 * task scope. When the task's signal aborts, `operator.onKill` runs once, and this returns only
 * after it settles.
 */
export async function runLifecycle(
  host: LifecycleHost,
  operator: BaseOperator<never, unknown>,
  options: LifecycleOptions = {},
): Promise<LifecycleOutcome> {
  const nextMethod = host.details.ti_context.next_method;
  if (nextMethod) return cannotResume(host.details, host.logs, nextMethod);
  const onKill = armOnKill(host, operator);
  try {
    return await runSteps(host, operator, options);
  } finally {
    onKill.disarm();
    await onKill.settled();
  }
}

/**
 * Call `operator.onKill` once when the task's signal aborts, which is when Airflow stops the task or
 * its timeout passes. An error from it is logged, so it cannot hide how the task itself ended.
 */
function armOnKill(
  host: LifecycleHost,
  operator: BaseOperator<never, unknown>,
): { disarm(): void; settled(): Promise<void> } {
  const { signal } = host.timeout;
  let running: Promise<void> | undefined;
  const kill = (): void => {
    if (running || !operator.onKill) return;
    running = (async () => {
      try {
        await runStep(host, "onKill", () => operator.onKill?.());
      } catch (err) {
        host.logs.error("onKill failed", {
          task_id: host.details.ti.task_id,
          error: errorMessage(err),
          stack: errorStack(err),
        });
      }
    })();
  };
  if (!operator.onKill) return { disarm: () => undefined, settled: async () => undefined };
  if (signal.aborted) kill();
  else signal.addEventListener("abort", kill, { once: true });
  return {
    disarm: () => signal.removeEventListener("abort", kill),
    settled: async () => running,
  };
}

async function runSteps(
  host: LifecycleHost,
  operator: BaseOperator<never, unknown>,
  options: LifecycleOptions,
): Promise<LifecycleOutcome> {
  const { details, scope, client, logs } = host;
  const taskId = details.ti.task_id;
  const step = <T>(name: LifecycleStep, work: () => T, fields?: Record<string, unknown>): T =>
    runStep(host, name, work, fields);

  let bound: BoundArgs;
  let args: never;
  try {
    bound = await step("bind", () => {
      const { bindings, argNames } = options.provider
        ? decodeProviderKwargs(options.provider, options.params ?? {})
        : {
            bindings: details.ti_context?.arg_bindings,
            argNames: options.argNames ?? NO_ARG_NAMES,
          };
      return resolveArgs(bindings, {
        client,
        signal: scope.ctx.signal,
        logs,
        argNames,
        ...(host.mapped && { mapped: host.mapped }),
      });
    });
    args = (options.params ? pickOperatorArgs(options.params, bound.args) : bound.args) as never;
  } catch (err) {
    // Before the operator ran, so nothing it might have written is at stake.
    const message = errorMessage(err);
    const outcome = err instanceof ArgBindingFailure ? err.outcome : "fail";
    if (outcome === "skip") {
      logs.info("Skipping this task instance", { task_id: taskId, reason: message });
      return buildSkippedTask();
    }
    logs.error("Cannot bind this task's call arguments", {
      task_id: taskId,
      error: message,
      stack: errorStack(err instanceof ArgBindingFailure ? (err.cause ?? err) : err),
    });
    return buildFailureResponse(details, message, { retry: outcome !== "fail_without_retry" });
  }

  try {
    const templates = pickTemplates(options, bound, args);
    if (templates.size > 0) {
      await step("render", () => renderTemplates(client, templates, args), {
        fields: [...templates.keys()],
      });
    }
    if (operator.preExecute) await step("preExecute", () => operator.preExecute?.(args));
    const result = await host.timeout.run(async () =>
      step("execute", () => operator.execute(args)),
    );
    if (operator.postExecute) await step("postExecute", () => operator.postExecute?.(args));
    if (host.doXcomPush && result !== undefined && result !== null) {
      await step("push", () =>
        client.setXCom({ key: XCOM_RETURN_KEY, value: result as JsonValue }),
      );
    }
    return buildSucceedTask({ assets: host.assets });
  } catch (err) {
    // An operator that destructured a bound argument under a name nothing folds to gets no error of
    // its own, so a failing task says what its call actually delivered.
    return outcomeOfThrown(details, logs, err, { bound_args: bound.names });
  }
}

/**
 * The object an operator class's hooks receive: each declared argument the call passed, by its
 * TypeScript name. Reading the bound arguments folds names, so a Python spelling binds too.
 * Copying them also keeps an argument the call left out from being logged as a miss. An argument
 * of format `"date-time"` is read back as a `Date`.
 */
function pickOperatorArgs(params: OperatorParams, bound: object): Record<string, unknown> {
  const picked: Record<string, unknown> = {};
  for (const [argument, { name, required, format }] of Object.entries(params)) {
    if (argument in bound) {
      const value = (bound as Record<string, unknown>)[argument];
      picked[argument] = format === "date-time" ? readDateTime(argument, value) : value;
    } else if (required === true) {
      throw new Error(
        `Required argument "${argument}" (Python "${name}") was not passed to this task`,
      );
    }
  }
  return picked;
}

/** A template field to render: the argument it belongs to, and the value the call passed. */
type TemplateField = { readonly argument: string; readonly value: JsonValue };

/**
 * The arguments to render, keyed by Python name. A template can only be in a value the call passed,
 * and only in a string, or in an array or object that holds one, which is all Python renders.
 */
function pickTemplates(
  { params, templateFields = [] }: LifecycleOptions,
  bound: BoundArgs,
  args: Record<string, unknown>,
): ReadonlyMap<string, TemplateField> {
  const templates = new Map<string, TemplateField>();
  if (!params || templateFields.length === 0) return templates;
  const passedAsValue = new Set([...bound.literalNames].map(foldArgName));
  for (const [argument, { name }] of Object.entries(params)) {
    if (!templateFields.includes(name) || !passedAsValue.has(foldArgName(argument))) continue;
    const value = args[argument];
    if (isJsonWithString(value)) templates.set(name, { argument, value });
  }
  return templates;
}

/** Whether `value` is plain JSON that holds a string. */
function isJsonWithString(value: unknown): value is JsonValue {
  if (typeof value === "string") return true;
  if (Array.isArray(value)) return isPlainJson(value) && value.some(isJsonWithString);
  return isPlainRecord(value) && isPlainJson(value) && Object.values(value).some(isJsonWithString);
}

function isPlainJson(value: unknown): boolean {
  if (value === null || ["string", "number", "boolean"].includes(typeof value)) return true;
  if (Array.isArray(value)) return value.every(isPlainJson);
  return isPlainRecord(value) && Object.values(value).every(isPlainJson);
}

/** Replace each template field in `args` with what the supervisor's Python sidecar renders it to. */
async function renderTemplates(
  client: CoordinatorClient,
  templates: ReadonlyMap<string, TemplateField>,
  args: Record<string, unknown>,
): Promise<void> {
  const rendered = await client.renderTemplateFields(
    Object.fromEntries([...templates].map(([name, { value }]) => [name, value])),
  );
  for (const [name, { argument }] of templates) {
    if (!Object.hasOwn(rendered, name)) {
      throw new Error(`The supervisor did not render the template field "${name}"`);
    }
    args[argument] = rendered[name];
  }
}

/** `TRIGGER_FAIL_REPR`: the `next_method` of a task Airflow could not resume. */
export const TRIGGER_FAIL = "__fail__";

/** The reason Airflow gave for a task it could not resume (`__fail__`), after logging its traceback. */
export function logResumeFailure(logs: LogChannel, kwargs: Record<string, unknown>): string {
  const traceback = kwargs["traceback"];
  if (Array.isArray(traceback)) logs.error(`Task could not be resumed:\n${traceback.join("\n")}`);
  return String(kwargs["error"] ?? "Unknown");
}

/**
 * The response for a task that starts with a `next_method` its code cannot resume. It fails
 * without retry, as running it again gives the same result, and the task's code does not run.
 */
export function cannotResume(
  details: StartupDetails,
  logs: LogChannel,
  nextMethod: string,
): RuntimeRetryTask | RuntimeTaskState {
  const nextKwargs = details.ti_context.next_kwargs;
  const message =
    nextMethod === TRIGGER_FAIL
      ? logResumeFailure(logs, isPlainRecord(nextKwargs) ? nextKwargs : {})
      : `Task cannot resume with next_method "${nextMethod}"`;
  logs.error("Task cannot resume a deferral", {
    task_id: details.ti.task_id,
    next_method: nextMethod,
    error: message,
  });
  return buildFailureResponse(details, message, { retry: false });
}

/**
 * The response for an error a task's work ended with. A `RescheduleSignal` asks Airflow to run the
 * task again, a `SkipError` skips it, and a `SensorTimeoutError` fails it without retry. Any other
 * error fails the task, or hands it back for retry. None of the first three pushes an XCom.
 */
export function outcomeOfThrown(
  details: StartupDetails,
  logs: LogChannel,
  err: unknown,
  fields: Record<string, unknown> = {},
): RuntimeRetryTask | RuntimeTaskState | RuntimeRescheduleTask {
  const taskId = details.ti.task_id;
  if (err instanceof RescheduleSignal) {
    logs.info("Sensor not done, rescheduling", {
      task_id: taskId,
      reschedule_date: err.date.toISOString(),
    });
    return buildRescheduleTask(err.date);
  }
  if (err instanceof SkipError) {
    logs.info("Skipping this task instance", { task_id: taskId, reason: err.message });
    return buildSkippedTask();
  }
  if (err instanceof SensorTimeoutError) {
    logs.error("Sensor timed out", { task_id: taskId, error: err.message });
    return buildFailureResponse(details, err.message, { retry: false });
  }
  return failTask(details, logs, err, fields);
}

/** Log the error a task's work ended with, and build the response that fails the task. */
export function failTask(
  details: StartupDetails,
  logs: LogChannel,
  err: unknown,
  fields: Record<string, unknown> = {},
): RuntimeRetryTask | RuntimeTaskState {
  const message = errorMessage(err);
  logs.error(err instanceof TaskTimeoutError ? "Task timed out" : "Task failed", {
    task_id: details.ti.task_id,
    error: message,
    stack: errorStack(err),
    ...fields,
  });
  return buildFailureResponse(details, message);
}

/** The response that ends a failed task: retry when it has tries left, else failed. */
export function buildFailureResponse(
  details: StartupDetails,
  message: string,
  {
    retry = true,
    loopDecision,
  }: { readonly retry?: boolean; readonly loopDecision?: LoopDecisionPayload } = {},
): RuntimeRetryTask | RuntimeTaskState {
  const endDate = new Date().toISOString();
  if (retry && details.ti_context.should_retry) {
    return {
      type: "RetryTask",
      end_date: endDate,
      retry_reason: message.slice(0, 500),
    };
  }
  return {
    type: "TaskState",
    state: "failed",
    end_date: endDate,
    ...(loopDecision !== undefined && { loop_decision: loopDecision }),
  };
}
