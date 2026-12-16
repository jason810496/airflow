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

// The Dag authoring surface: `new Dag(dagId)`, `dag.task(taskId, handler)`, and
// the factory it returns. Calling a factory declares the task's place in the
// Dag and supplies its arguments, the way calling a TaskFlow function does in
// Python.

import type { CoordinatorClient } from "../coordinator/client.js";
import {
  DAG_SCHEMA_FIELDS,
  TASK_SCHEMA_FIELDS,
  type GeneratedDagFields,
  type GeneratedTaskFields,
} from "../generated/dag-schema-fields.js";
import { checkTaskAssets, hasAssetBrand } from "./assets.js";
import { brand, DUPLICATE_COPY_HINT, hasBrand } from "./brand.js";
import type { Callbacks } from "./callbacks.js";
import type { JsonCompatible, JsonValue } from "./client-types.js";
import { checkDagCallbacks, checkTaskCallbacks, isCallbackObject } from "./dag-callbacks.js";
import { buildDagGraph } from "./dag-graph.js";
import type { DeadlineAlert } from "./deadlines.js";
import { errorMessage } from "./error-message.js";
import type { UntilCallable } from "./loop.js";
import { createLoopGate } from "./loop-gate.js";
import {
  addSourceMethods,
  getSourceNode,
  getSourceRefs,
  isMappedTaskRef,
  isSource,
  makeMappedTaskRef,
  type ConcatSource,
  type ElementOf,
  type ElementsOf,
  type ElementsOrFill,
  type Expandable,
  type HasElements,
  type MapCallable,
  type MappableTaskFactory,
  type MappedTaskRef,
  type MapSource,
  type ZipOptions,
  type ZipSource,
} from "./mapping.js";
import type { XComSequence } from "./xcom-sequence.js";
import { getCurrentModuleSource } from "./module-source.js";
import { isOperator, isOwnOperator, type Operator } from "./operator.js";
import {
  checkDagFields,
  checkExecutorConfig,
  type AccessControl,
  type ExecutorConfig,
  type OwnerLinks,
} from "./dag-fields.js";
import { checkParams, type Params } from "./params.js";
import {
  checkRetryPolicy,
  retryPolicyKind,
  type NoRetryPolicy,
  type RetryPolicy,
} from "./retry.js";
import { BaseSensor } from "./sensor.js";
import {
  resolveSensorSettings,
  splitSensorOptions,
  type PokeFunction,
  type ResolvedSensorSettings,
  type SensorOptions,
  type SensorSettings,
} from "./sensor-settings.js";
import { getClient, type DagRunType, type TaskFunction } from "./task.js";
import { hasTimetableBrand } from "./timetable.js";

/** Internal: whether `value` is an object literal, not an array or a class instance. */
export function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

/**
 * A copy of `spec` that nothing can change afterwards.
 *
 * Nothing reads a spec until the Dag is packed, long after the author's module
 * has run, so an edit of the object they passed would silently change what
 * ships. A shallow freeze is not enough: `tags` is an array the author still
 * holds a reference to.
 */
function freezeSpec<TSpec extends object>(spec: TSpec, describe: () => string): TSpec {
  return deepFreeze(spec, describe, new WeakSet()) as TSpec;
}

function deepFreeze(value: unknown, describe: () => string, seen: WeakSet<object>): unknown {
  if (typeof value !== "object" || value === null) return value;
  // `startDate` and `endDate` are Dates, and a Date's setters change it in
  // place, so the recorded spec takes a copy. Freezing would not help:
  // Object.freeze does not stop setFullYear.
  if (value instanceof Date) return new Date(value.getTime());
  // A Timetable, an asset, a retry policy and a callback or deadline reference are immutable, so
  // they are recorded as they are.
  if (
    hasTimetableBrand(value) ||
    hasAssetBrand(value) ||
    retryPolicyKind(value) !== undefined ||
    isCallbackObject(value)
  ) {
    return value;
  }
  if (seen.has(value)) {
    throw new Error(`${describe()} refers back to itself, so it cannot be recorded`);
  }
  seen.add(value);
  if (Array.isArray(value)) {
    const frozen = Object.freeze(value.map((element) => deepFreeze(element, describe, seen)));
    // `seen` holds the objects above this one, so an object that appears twice is not a cycle.
    seen.delete(value);
    return frozen;
  }
  if (!isPlainRecord(value)) {
    // Passed through, this would be neither copied nor frozen, so the author
    // could still change what ships.
    throw new Error(
      `${describe()} holds a ${kindOf(value)}, which cannot be recorded; a spec field takes a ` +
        "string, number, boolean, Date, or an array of them",
    );
  }
  const copy: Record<string, unknown> = {};
  for (const [key, nested] of Object.entries(value)) {
    copy[key] = deepFreeze(nested, describe, seen);
  }
  seen.delete(value);
  return Object.freeze(copy);
}

function kindOf(value: object): string {
  const prototype = Object.getPrototypeOf(value) as { constructor?: { name?: string } } | null;
  return prototype?.constructor?.name ?? "value";
}

const DAG_SPEC_KEYS: ReadonlySet<string> = new Set([
  ...Object.keys(DAG_SCHEMA_FIELDS),
  "queue",
  "params",
  "ownerLinks",
  "accessControl",
  "allowedRunTypes",
  "rerunWithLatestVersion",
  "retryPolicy",
  "executor",
  "onSuccessCallback",
  "onFailureCallback",
  "deadline",
  "callbackQueue",
  "callbackExecutor",
]);
// `taskId` is hand-written rather than generated: the schema's task_id is
// serializer-owned, and this is the authoring surface's own way to set it.
// So are `params` and `executorConfig`, which the schema types as objects of arbitrary shape.
const TASK_SPEC_KEYS: ReadonlySet<string> = new Set([
  ...Object.keys(TASK_SCHEMA_FIELDS),
  "taskId",
  "params",
  "executorConfig",
  "retryPolicy",
  "onExecuteCallback",
  "onSuccessCallback",
  "onFailureCallback",
  "onRetryCallback",
  "onSkippedCallback",
]);

/**
 * Dag-level options: the schedule, the tags, how many runs may be active, and
 * the rest of what `DAG(...)` takes in Python.
 *
 * Every field is optional, so `{}` stays valid and a field added later cannot
 * break a call site. An unknown key is rejected, so a misspelled field is an
 * error rather than a Dag that quietly ignores it.
 *
 * `queue` is hand-written: Airflow's schema has no Dag-level queue, but every
 * task of a native Dag runs on the same coordinator, so the queue that routes
 * them there belongs on the Dag rather than on each task. So are `params`,
 * `ownerLinks`, `accessControl`, `allowedRunTypes` and `rerunWithLatestVersion`,
 * which its schema types as objects or as nullable values, and `retryPolicy`, which is code. The
 * callbacks, `deadline`, `executor`, `callbackQueue` and `callbackExecutor` are hand-written too.
 */
export interface DagSpec extends GeneratedDagFields {
  /**
   * Queue the Dag's tasks run on, unless a task names its own.
   *
   * A native Dag's tasks are executed by the Node coordinator, which the
   * deployment's `queue_to_coordinator` maps a queue to, so this is what
   * routes them there. `queue` on a {@link TaskSpec} wins for that task.
   * A `queue` that is set cannot be blank.
   */
  readonly queue?: string;
  /**
   * Params of the Dag, by name. They fill the trigger form, and each task reads the resolved values
   * through `getParams()`. A Dag run's `conf` is validated against them when the run is created.
   */
  readonly params?: Params;
  /** Links shown for the Dag's owners in the Dag list, by owner name. */
  readonly ownerLinks?: OwnerLinks;
  /**
   * What each role may do with the Dag, as permissions by resource, such as
   * `{ viewers: { DAGs: ["can_read"] } }`. Airflow reads it only when the FAB auth manager is
   * configured, as it does for a Python Dag.
   */
  readonly accessControl?: AccessControl;
  /**
   * The run types the Dag accepts, such as `["scheduled", "manual"]`. Airflow rejects a run of any
   * other type. Leave it out, or leave it empty, to accept every type.
   */
  readonly allowedRunTypes?: readonly DagRunType[];
  /**
   * Whether a cleared or rerun task uses the latest bundle version. Leave it out to follow
   * `[core] rerun_with_latest_version`.
   */
  readonly rerunWithLatestVersion?: boolean;
  /**
   * The retry policy of every task that sets none of its own. A task's own policy replaces this
   * one, and the two never merge.
   *
   * ```ts
   * new Dag("orders", {
   *   retryPolicy: RetryPolicy.rules(RetryRule.on(AuthError, RetryDecision.fail())),
   * });
   * ```
   */
  readonly retryPolicy?: RetryPolicy;
  /**
   * The executor of the Dag's tasks, unless a task names its own. Airflow keeps it on each task, so
   * `executor` on a {@link TaskSpec} wins for that task. A callback of the Dag falls back to it, as
   * `callbackExecutor` does.
   */
  readonly executor?: string;
  /**
   * What runs when the Dag run succeeds: a function, a `callbackRef()`, or an array of them in the
   * order they run. The functions run in the SDK runtime and the references in Python. A Dag with a
   * function needs a `callbackQueue` or a `queue`, which must map to a coordinator.
   *
   * ```ts
   * new Dag("daily_report", {
   *   queue: "typescript",
   *   onSuccessCallback: [notifyTeam, callbackRef("my_plugin.alerts.notify", { channel: "#ops" })],
   * });
   * ```
   */
  readonly onSuccessCallback?: Callbacks;
  /** What runs when the Dag run fails. Takes what {@link DagSpec.onSuccessCallback} takes. */
  readonly onFailureCallback?: Callbacks;
  /**
   * Alerts that call a callback when a Dag run is still running a set time after a reference. See
   * {@link DeadlineAlert}.
   *
   * ```ts
   * new Dag("daily_report", {
   *   queue: "typescript",
   *   deadline: [
   *     { name: "sla", reference: deadlines.dagRunQueuedAt(), interval: 3600, callback: escalate },
   *   ],
   * });
   * ```
   */
  readonly deadline?: readonly DeadlineAlert[];
  /**
   * The queue that Dag and deadline callbacks run on, which must map to a coordinator. Default:
   * `queue`. A deadline alert's own `queue` wins for its callback.
   */
  readonly callbackQueue?: string;
  /** The executor that Dag and deadline callbacks run on. Default: `executor`. */
  readonly callbackExecutor?: string;
}

/**
 * Task-level options: the retries, the pool, the trigger rule, and the rest of
 * what an operator takes in Python.
 *
 * The task id is here too, for a handler whose id is not given positionally.
 * Optional and record-only on the same terms as {@link DagSpec}.
 */
export interface TaskSpec extends Omit<GeneratedTaskFields, "triggerRule" | "weightRule"> {
  /** Maps to the schema key `trigger_rule` (schema default `"all_success"`). */
  readonly triggerRule?: TriggerRule;
  /** Maps to the schema key `weight_rule` (schema default `"downstream"`). */
  readonly weightRule?: WeightRule;
  /**
   * Airflow task ID, when it should not be the handler's function name.
   *
   * `dag.task(handler)` takes the id from the handler's name. Set this for an
   * id that has to outlive that name, or for an anonymous handler, which has
   * no name to take one from.
   */
  readonly taskId?: string;
  /**
   * Params of this task, by name. They are added to the Dag's, and a param with the Dag's name
   * replaces it for this task. The task reads the resolved values through `getParams()`.
   */
  readonly params?: Params;
  /** Settings for the executor that runs the task, such as `{ KubernetesExecutor: { image: "worker:2" } }`. */
  readonly executorConfig?: ExecutorConfig;
  /**
   * The retry policy of this task: a function, `RetryPolicy.rules(...)`, `RetryPolicy.chain(...)`
   * or `retryPolicyRef(...)`. It replaces the Dag's policy for this task. `RetryPolicy.none()` opts
   * the task out of the Dag's policy, so only its `retries` apply. Throw a `FailTaskError` to fail
   * without asking the policy.
   *
   * ```ts
   * dag.task("fetch", fetch, {
   *   retries: 3,
   *   retryPolicy: (error) =>
   *     error instanceof RateLimitError
   *       ? RetryDecision.retry({ delay: error.retryAfter })
   *       : RetryDecision.default(),
   * });
   * ```
   */
  readonly retryPolicy?: RetryPolicy | NoRetryPolicy;
  /**
   * What runs before the task function: a function, a `callbackRef()`, or an array of them. A
   * callback that throws is logged and the task still runs. A `callbackRef()` takes no `executor`
   * here.
   */
  readonly onExecuteCallback?: Callbacks;
  /** What runs after the task succeeds. Takes what {@link TaskSpec.onExecuteCallback} takes. */
  readonly onSuccessCallback?: Callbacks;
  /**
   * What runs after the task fails. The callback's `error` is the failure message. Takes what
   * {@link TaskSpec.onExecuteCallback} takes.
   *
   * ```ts
   * dag.task("load", load, {
   *   onFailureCallback: [
   *     pageTask,
   *     callbackRef("airflow.providers.smtp.notifications.smtp.SmtpNotifier", { to: "a@example.com" }),
   *   ],
   * });
   * ```
   */
  readonly onFailureCallback?: Callbacks;
  /** What runs when the task goes up for retry. Takes what {@link TaskSpec.onExecuteCallback} takes. */
  readonly onRetryCallback?: Callbacks;
  /** What runs when the task is skipped. Takes what {@link TaskSpec.onExecuteCallback} takes. */
  readonly onSkippedCallback?: Callbacks;
}

// Carries a reference's return type without carrying a value. It is only declared, so there is no
// symbol at run time to read or write the property with; it exists so `TaskRef<boolean>` and
// `TaskRef<number>` are different types to the compiler. Exported for the mapping types, which
// read the return type off it.
export declare const RETURN_TYPE: unique symbol;

/**
 * A reference to the result of one task, returned by calling that task.
 *
 * `TReturn` is the handler's return type, so a construct that needs a
 * particular one can ask for it. A reference of a narrower type is usable
 * wherever a wider one is: a `TaskRef<number>` is a `TaskRef<unknown>`.
 *
 * A reference carries a hidden brand, so a hand-written `{dagId, taskId}`
 * object is not one: an input also takes a plain JSON value, and without the
 * brand such an object could not be told apart from an upstream reference.
 */
/**
 * What an order-only edge can connect: a task, or a whole task group.
 *
 * The TypeScript counterpart of Python's `DAGNode` and the Go SDK's
 * `airflow.Node`. A group carries edges as a task does, so `before` and
 * `after` take either.
 */
export interface Node {
  /** Identifier of the Dag this node belongs to. */
  readonly dagId: string;
  /**
   * Run this node before each of `downstream`, carrying no value — the
   * TypeScript spelling of Python's `>>`.
   */
  before(...downstream: readonly Node[]): Node;
  /** Run this node after each of `upstream`, carrying no value — Python's `<<`. */
  after(...upstream: readonly Node[]): Node;
}

export interface TaskRef<TReturn = unknown> extends Node {
  /** Identifier of the Dag this task belongs to. */
  readonly dagId: string;
  /** Airflow task ID, including any TaskGroup prefix. */
  readonly taskId: string;
  /** @internal Never set; see {@link RETURN_TYPE}. */
  readonly [RETURN_TYPE]?: TReturn;
  /**
   * Run this task before each of `downstream`, carrying no value — the
   * TypeScript spelling of Python's `>>`.
   *
   * ```ts
   * loaded.before(cleaned, notified); // loaded >> [cleanup, notify]
   * ```
   *
   * Variadic, so one call fans out, and it returns its own receiver rather
   * than its arguments: a fan-out has no single "next" reference to hand back.
   * Declaring an edge that already exists changes nothing.
   */
  before(...downstream: readonly Node[]): TaskRef<TReturn>;
  /**
   * Run this task after each of `upstream`, carrying no value — Python's `<<`.
   *
   * ```ts
   * cleaned.after(loaded, transformed); // [load, transform] >> cleanup
   * ```
   *
   * Fan-*in* that carries data is the wiring object instead
   * (`summarize({ north: extractNorth(), south: extractSouth() })`), so each
   * direction has an answer: named keys when values flow, `after` when only
   * order does.
   */
  after(...upstream: readonly Node[]): TaskRef<TReturn>;
  /**
   * Apply `fn` to each element of this task's list or record, as a source for `expand`.
   *
   * ```ts
   * measure.expand({ path: files.map((path) => path.trim()) });
   * ```
   */
  map<U>(this: TaskRef<HasElements>, fn: MapCallable<ElementOf<TReturn>, U>): MapSource<U>;
  /** Pair this task's elements with the others', as a source for `expand`. */
  zip<const S extends readonly Expandable[]>(
    this: TaskRef<HasElements>,
    ...others: S
  ): ZipSource<[ElementOf<TReturn>, ...ElementsOf<S>]>;
  zip<const S extends readonly Expandable[], F extends JsonValue>(
    this: TaskRef<HasElements>,
    ...others: [...S, ZipOptions<F>]
  ): ZipSource<[ElementOf<TReturn> | F, ...ElementsOrFill<S, F>]>;
  /** Append the others' elements to this task's, as a source for `expand`. */
  concat(
    this: TaskRef<HasElements>,
    ...others: readonly Expandable<ElementOf<TReturn>>[]
  ): ConcatSource<ElementOf<TReturn>>;
}

/**
 * A scope that declares tasks under a shared id prefix, and carries edges as a
 * whole — Python's `TaskGroup`, spelled to TypeScript convention.
 *
 * Offers the same `task`, `taskGroup`, `if` and `switch` methods as the Dag,
 * so nesting is the same call at every depth. Each id it declares is prefixed
 * with the group id unless {@link TaskGroupOptions.prefixGroupId} turns that
 * off, and the group itself stands at either end of an edge, so a whole group
 * can be ordered against a task or against another group.
 */
export interface TaskGroupRef extends Node {
  /** Identifier of the Dag this group belongs to. */
  readonly dagId: string;
  /** Group ID, including any enclosing group's prefix. */
  readonly groupId: string;
  /**
   * Declare a task an operator runs, such as `triggerDagRun(...)`, prefixed the same way. An
   * operator that is a sensor takes sensor settings in its options.
   */
  task<TArgs extends object | void = void, TResult = unknown>(
    taskId: string,
    operator: Operator<TArgs, TResult>,
    options?: SensorOptions,
  ): TaskFactory<TArgs, TResult>;
  task<TArgs extends object | void = void, TResult = unknown>(
    operator: Operator<TArgs, TResult>,
    options: SensorOptions,
  ): TaskFactory<TArgs, TResult>;
  /** Declare a task in this group; its id carries the group prefix unless it is turned off. */
  task<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  /** Declare a task whose id is the handler's function name, prefixed the same way. */
  task<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  /** Declare a sensor in this group, as {@link Dag.sensor} does; its id carries the group prefix. */
  sensor<TArgs extends object | void = void, TValue = unknown>(
    taskId: string,
    poke: PokeFunction<TArgs, TValue>,
    options?: SensorOptions,
  ): TaskFactory<TArgs, TValue | undefined>;
  /** Declare a setup task in this group, as {@link Dag.setup} does; its id carries the group prefix. */
  setup<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  /** Declare a setup task whose id is the handler's function name, prefixed the same way. */
  setup<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  /** Declare a teardown task in this group, as {@link Dag.teardown} does; its id carries the group prefix. */
  teardown<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  /** Declare a teardown task whose id is the handler's function name, prefixed the same way. */
  teardown<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  /** Nest a group inside this one. */
  taskGroup(groupId: string, options?: TaskGroupOptions): TaskGroupRef;
  /** Declare a condition in this group; its id is prefixed as a task's is. */
  if<TArgs extends object | void = void>(
    handler: (args: TArgs) => boolean | Promise<boolean>,
    ...args: DeciderArgs<NoInfer<TArgs>>
  ): Condition;
  /** Declare a switch in this group; its id is prefixed as a task's is. */
  switch<TArgs extends object | void = void>(
    handler: (args: TArgs) => BranchTarget | Promise<BranchTarget>,
    ...args: DeciderArgs<NoInfer<TArgs>>
  ): Branch;
  /**
   * Run this group again and again, `maxIterations` times at most, as a task loop.
   *
   * With no handler the loop runs exactly `maxIterations` times. With one, `until` runs after
   * every iteration as the loop's gate task and decides whether another follows; it reads what
   * the body produced through `inputs`, wired as a task's own inputs are.
   *
   * ```ts
   * const refine = dag.taskGroup("refine");
   * const evaluated = evaluate({ estimate: improve() });
   * refine.loop(accurateEnough, { result: evaluated }, { maxIterations: 10 });
   *
   * poll.loop({ maxIterations: 3 }); // a fixed count, with no handler
   * ```
   *
   * The gate is an ordinary task of the group, named after `until`, or `__loop_gate` when there is
   * no handler. If a task already has that name, the gate gets a `__1` style suffix, as in Python.
   * A body task declared after `loop()` that takes the gate's name moves the gate on, as if the body
   * had come first. `options` also takes the gate's {@link TaskSpec}, such as `taskId` and
   * `retries`, but not `triggerRule`, `dependsOnPast`, `startDate` or `endDate`, which would change
   * when the gate runs. A handler that still says to continue at `maxIterations` fails the gate,
   * without a retry.
   *
   * The body has to end in one task, the terminal task, whose result is the iteration's answer and
   * what {@link LoopContext.getPrevious} reads. Inside the loop a body task's reference reads that
   * iteration's value. A task outside the loop reads every iteration's value through
   * {@link LoopRef.all}, and runs after the last iteration; the bare reference is rejected there
   * when the Dag is read. Order the whole loop against other tasks through the {@link LoopRef} this
   * returns: an order-only edge from a body task to a task outside the loop is rejected too, since it
   * would follow one iteration. A loop cannot be nested in another. Call it once per group, after or
   * before filling the group.
   *
   * A body task can be mapped and expands again in every iteration. Only a task of the same loop can
   * expand over a body task's output, and the Dag is rejected when it is read otherwise. The terminal
   * task can be mapped too: `getPrevious` and the gate then read its instances as an `XComSequence`.
   */
  loop(options: LoopOptions): LoopRef;
  /**
   * Run this group as a task loop whose gate is the handler `until`. It runs after every iteration
   * and returns a boolean or a {@link LoopDecision}; `inputs` wires its own data as a task's inputs
   * are wired, and `options` takes `maxIterations` and the gate's {@link TaskSpec}.
   *
   * ```ts
   * refine.loop(accurateEnough, { result: evaluated }, { maxIterations: 10 });
   * ```
   *
   * The gate's name, the body's terminal task, how a task outside the loop reads the body and how
   * to order the loop are the rules of `loop(options)`.
   */
  loop<TArgs extends object>(
    until: UntilCallable<TArgs>,
    // NoInfer keeps TArgs coming from the handler alone, so inputs is checked key by key against
    // it rather than widening it, as dag.if takes its inputs.
    inputs: TaskInputs<NoInfer<TArgs>>,
    options: LoopOptions,
  ): LoopRef;
  before(...downstream: readonly Node[]): TaskGroupRef;
  after(...upstream: readonly Node[]): TaskGroupRef;
}

/** Options of a loop, the trailing argument of `loop()`: the bound, and the gate task's own spec. */
export interface LoopOptions extends Omit<
  TaskSpec,
  "triggerRule" | "dependsOnPast" | "startDate" | "endDate" | "onFailureFailDagrun"
> {
  /**
   * The most iterations the loop runs, a positive integer. A loop with an `until` handler fails,
   * without a retry, when the handler still says to continue at this iteration.
   */
  readonly maxIterations: number;
}

/** The {@link TaskSpec} fields a loop's gate rejects: each would change when the gate runs. */
const LOOP_GATE_REJECTED_OPTIONS = [
  "triggerRule",
  "dependsOnPast",
  "startDate",
  "endDate",
] as const satisfies readonly Exclude<keyof TaskSpec, keyof LoopOptions>[];

/**
 * A task group that runs as a loop, returned by {@link TaskGroupRef.loop}.
 *
 * Its edges order the whole loop: a task after it waits for the last iteration, and one before it
 * runs once before the first.
 */
export interface LoopRef extends Node {
  /** Group ID of the loop, including any enclosing group's prefix. */
  readonly groupId: string;
  /**
   * Every iteration's value of `task`, in iteration order: what a task outside the loop reads.
   *
   * ```ts
   * const loop = refine.loop(accurateEnough, { result: evaluated }, { maxIterations: 10 });
   * report({ history: loop.all(evaluated) }); // XComSequence<Metrics>
   * ```
   *
   * A mapped task of the loop gives every instance of every iteration, ordered by iteration and
   * then by map index:
   *
   * ```ts
   * const doubled = body.task(double).expand({ n: produce });
   * report({ values: loop.all(doubled) }); // XComSequence<number>
   * ```
   *
   * The reading task runs after the last iteration. The reference it returns cannot be ordered:
   * order the whole loop through the {@link LoopRef} instead.
   *
   * @throws when `task` is not a task of this loop, or when the returned reference is used with
   * `before()`, `after()`, `Label.of(...).on()`, `then()` or `case()`.
   */
  all<TElement>(task: MappedTaskRef<TElement>): TaskRef<XComSequence<TElement>>;
  all<TReturn>(task: TaskRef<TReturn>): TaskRef<XComSequence<TReturn>>;
  before(...downstream: readonly Node[]): LoopRef;
  after(...upstream: readonly Node[]): LoopRef;
}

/** Options of a task group, the trailing argument of `taskGroup()`. */
export interface TaskGroupOptions {
  /**
   * Whether the ids declared in the group are prefixed with the group's, as
   * in `staging.load`. On by default, as in Python; turning it off keeps them
   * as written, as `prefix_group_id=False` does, so they have to be unique
   * across the Dag.
   */
  readonly prefixGroupId?: boolean;
  /** Name the UI shows for the group instead of its id, as `group_display_name`. */
  readonly groupDisplayName?: string;
  /** Tooltip of the group's node in the UI. */
  readonly tooltip?: string;
  /** Markdown documentation of the group, shown in the UI. */
  readonly docMd?: string;
  /**
   * Fill color of the group's node in the graph view: a raw color (a hex code
   * or a CSS name) or a Chakra token such as `blue.500`, as `ui_color`.
   */
  readonly uiColor?: string;
  /** Label color of the group's node in the graph view, in the same forms as `uiColor`. */
  readonly uiFgColor?: string;
}

/**
 * An order-only edge of a Dag, between two node IDs.
 *
 * An endpoint is a task ID or a group ID; the two share one namespace, so a
 * bare ID names exactly one node. {@link TaskGroupRecord} is what tells a
 * consumer which kind an endpoint is, and which tasks a group endpoint stands
 * for.
 *
 * Kept apart from the wiring a factory call records, because an edge that
 * carries no value has no argument name to be recorded under.
 */
export interface OrderEdge {
  readonly upstream: string;
  readonly downstream: string;
  readonly label?: string;
}

/**
 * Internal: one label that a call of `before` or `after` set on an order-only edge. `receiver` is
 * the end of the edge whose method was called.
 */
export interface EdgeLabelling {
  readonly upstream: string;
  readonly downstream: string;
  readonly label: string;
  readonly receiver: "upstream" | "downstream";
}

// A task id cannot hold a NUL, so a joined pair cannot collide with one.
const EDGE_KEY_SEPARATOR = "\u0000";

/**
 * Internal: one group of a Dag, and the tree beneath it. The options the
 * group was declared with, other than `prefixGroupId`, are carried as given.
 */
export interface TaskGroupRecord extends Omit<TaskGroupOptions, "prefixGroupId"> {
  /** Group ID, including any enclosing group's prefix. */
  readonly groupId: string;
  /** Enclosing group's ID, absent for a group declared on the Dag itself. */
  readonly parentGroupId?: string;
  /** Whether the IDs declared in this group carry its ID as a prefix. */
  readonly prefixGroupId: boolean;
  /** Task IDs declared directly in this group, in declaration order. */
  readonly taskIds: readonly string[];
  /** Group IDs nested directly in this group, in declaration order. */
  readonly childGroupIds: readonly string[];
}

/** Separates a group ID from what it contains, as Python's `prefix_group_id` does. */
const GROUP_SEPARATOR = ".";

/**
 * Internal: suffixes of the join nodes the Airflow UI draws at each end of a
 * task group, as Python's `TaskGroup.upstream_join_id` and
 * `downstream_join_id` name them.
 */
export const UPSTREAM_JOIN_SUFFIX = ".upstream_join_id";
export const DOWNSTREAM_JOIN_SUFFIX = ".downstream_join_id";
const JOIN_SUFFIXES = [UPSTREAM_JOIN_SUFFIX, DOWNSTREAM_JOIN_SUFFIX];

/** The Dag's own view of a group, which it appends to as an author declares. */
interface MutableTaskGroupRecord extends TaskGroupRecord {
  readonly taskIds: string[];
  readonly childGroupIds: string[];
}

/** Whether `value` is a task group returned by any copy of this package. */
function isTaskGroupRef(value: unknown): value is TaskGroupRef {
  return hasBrand(value, "TaskGroupRef");
}

/** The ID an edge endpoint is recorded under: a task ID or a group ID. */
function nodeId(node: Node): string | undefined {
  if (isTaskRef(node) || isMappedTaskRef(node)) return node.taskId;
  if (isTaskGroupRef(node)) return node.groupId;
  return undefined;
}

/** Internal: whether `value` is a TaskRef returned by any copy of this package. */
export function isTaskRef(value: unknown): value is TaskRef {
  return hasBrand(value, "TaskRef");
}

function isBranchTarget(value: unknown): value is BranchTarget {
  return isTaskRef(value) || isMappedTaskRef(value);
}

/** A reference or a map(), zip() or concat() result: an object that is not a record of inputs. */
function isReferenceLike(value: unknown): boolean {
  return isBranchTarget(value) || isSource(value);
}

// What a placed construct stands for at either end of an edge: a condition or branch its deciding
// task, a loop its group.
const placedNodes = new WeakMap<object, Node>();

// Each reference a loop's `all()` returned, to the body task whose every iteration it reads.
const allIterationReads = new WeakMap<object, TaskRef | MappedTaskRef>();

const labelledNodes = new WeakMap<
  object,
  { readonly nodes: readonly Node[]; readonly text: string }
>();

function resolveNode(node: Node): Node {
  if (typeof node !== "object" || node === null) return node;
  return placedNodes.get(node) ?? node;
}

/** `use` is the call that was given `node`, such as `before() or after()`. */
function rejectAllIterations(node: unknown, use: string): void {
  if (typeof node !== "object" || node === null || !allIterationReads.has(node)) return;
  const { dagId, taskId } = node as TaskRef;
  throw new Error(
    `The all() of "${taskId}" of Dag "${dagId}" cannot be used with ${use}. Order the whole ` +
      "loop through the reference loop() returned",
  );
}

/**
 * A text label for an edge. The Airflow UI shows the label on the edge in the graph, as it does
 * for Python's `Label`. The text comes before the task that the label is put on. That way the
 * text sits between the two tasks of the edge in the code, just as the label sits between them in
 * the graph:
 *
 * ```ts
 * // load >> Label("when empty") >> report_empty
 * loaded.before(Label.of("when empty").on(reportedEmpty));
 * // load >> Label("always") >> cleanup
 * cleaned.after(Label.of("always").on(loaded));
 * ```
 */
export class Label {
  readonly #text: string;

  // The constructor is private only in TypeScript. Plain JavaScript can still call
  // `new Label("")`, so the text check lives here and not in `of`. A check in `of` would not run
  // for that call.
  private constructor(text: string) {
    if (typeof text !== "string") {
      throw new Error(
        `Label.of() takes a string to name the edge with, not ${describeValue(text)}`,
      );
    }
    if (text.trim() === "") {
      throw new Error(
        "Label.of() takes the text to put on the edge, not " +
          (text === "" ? "an empty string" : "a blank string"),
      );
    }
    this.#text = text;
  }

  /**
   * Make a label with the given `text`. Use `on` to put the label on edges. `text` must not be
   * empty or only whitespace.
   */
  static of(text: string): Label {
    return new Label(text);
  }

  /**
   * Put the label on each edge that a `before` or `after` call draws between its receiver and
   * `node` or a node in `more`.
   *
   * So each edge of a fan-out can have its own label, and one label can go on several edges:
   *
   * ```ts
   * checked.before(Label.of("rows found").on(processed), Label.of("no rows").on(reportedEmpty));
   * // load >> Label("forks") >> [report_empty, notify]
   * loaded.before(Label.of("forks").on(reportedEmpty, notified));
   * ```
   *
   * Pass the value that `on` returns to `before` or `after`. Calling `before` or `after` on that
   * value throws an error.
   */
  on(node: Node, ...more: readonly Node[]): Node {
    const text = this.#text;
    const nodes = [node, ...more].flatMap((each) => {
      rejectAllIterations(each, "Label.of(...).on()");
      // Labelling a labelled node again replaces its label.
      const labelled = labelledNodes.get(each);
      if (labelled !== undefined) return labelled.nodes;
      const target = resolveNode(each);
      if (nodeId(target) === undefined) {
        throw new Error(
          `Label.of(${JSON.stringify(text)}).on() takes a task or task group reference, ` +
            `not ${describeValue(each)}`,
        );
      }
      return [target];
    });
    const { dagId } = nodes[0]!;
    const stranger = nodes.find((each) => each.dagId !== dagId);
    if (stranger !== undefined) {
      throw new Error(
        `Label.of(${JSON.stringify(text)}).on() takes nodes of one Dag, but ` +
          `"${nodeId(nodes[0]!)}" is in Dag "${dagId}" and "${nodeId(stranger)}" is in Dag ` +
          `"${stranger.dagId}"`,
      );
    }
    const ids = nodes.map((each) => `"${nodeId(each)}"`).join(", ");
    const misuse = (verb: "before" | "after"): never => {
      throw new Error(
        `Label.of(${JSON.stringify(text)}) on ${ids} of Dag "${dagId}" labels edges, so pass it ` +
          `to before() or after() rather than calling ${verb}() on it`,
      );
    };
    const labelled: Node = {
      dagId,
      before: () => misuse("before"),
      after: () => misuse("after"),
    };
    brand(labelled, "LabelledNode");
    labelledNodes.set(labelled, { nodes, text });
    return Object.freeze(labelled);
  }
}

function isLabelledNode(value: unknown): boolean {
  return hasBrand(value, "LabelledNode");
}

/**
 * The first reference reachable inside `value`, or `undefined` when there is
 * none.
 *
 * A reference is an edge, and an edge has to be an input in its own right: one
 * buried in an array or an object is data the serializer would write into the
 * Dag verbatim, leaving the task running without the upstream it was given.
 * TypeScript rejects that for a well-typed argument, so this catches the `any`,
 * the cast and the plain-JavaScript caller.
 */
export function findNestedTaskRef(
  value: unknown,
  seen: WeakSet<object>,
): { readonly taskId: string } | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  if (isBranchTarget(value)) return value;
  const source = getSourceNode(value);
  if (source !== undefined) return getSourceRefs(source)[0];
  const labelled = labelledNodes.get(value);
  if (labelled !== undefined) return labelled.nodes.find(isBranchTarget);
  // A literal that refers back to itself is not JSON either, but it reaches
  // here before anything else has rejected it.
  if (seen.has(value)) return undefined;
  seen.add(value);
  for (const nested of Array.isArray(value) ? value : Object.values(value)) {
    const found = findNestedTaskRef(nested, seen);
    if (found) return found;
  }
  return undefined;
}

/**
 * One input of a task: the upstream task that produces the value, or the value.
 *
 * A literal is restricted to the JSON-compatible part of the argument's type,
 * because it has to survive the trip through the serialized Dag. An argument
 * that cannot be expressed as JSON at all, such as a `Date`, can only be given
 * a reference.
 */
export type TaskInput<TValue> = TaskRef<TValue> | JsonCompatible<TValue>;

/** The inputs of a task, keyed by the name of the argument each one supplies. */
export type TaskInputs<TArgs> = {
  [K in keyof TArgs]:
    | TaskRef
    | JsonCompatible<TArgs[K]>
    // A mapped task is read whole, as a reduce, only where the argument is a sequence.
    | (TArgs[K] extends XComSequence<infer E> ? MappedTaskRef<E> : never);
};

/**
 * What `dag.task(...)` returns: call it to declare where the task sits in the Dag.
 *
 * A handler takes one object of named arguments, and the call names each
 * input. An input is either another task's reference, which makes this task
 * wait for that task and receive its result, or a literal value:
 *
 * ```ts
 * const extract = dag.task("extract", async (): Promise<number> => 42);
 * const transform = dag.task(
 *   "transform",
 *   async ({ rows, region }: { rows: number; region: string }) => rows,
 * );
 * const load = dag.task("load", async ({ total }: { total: number }) => {});
 *
 * const extracted = extract();
 * load({ total: transform({ rows: extracted, region: "us" }) });
 * ```
 *
 * The call is checked argument by argument: every one has to be supplied, and
 * a literal has to match its argument's type.
 *
 * A task that takes arguments can also be mapped, one instance per element, with
 * `expand`, `expandKwargs` and `partial`. Each of them counts as the task's one call:
 *
 * ```ts
 * const sizes = transform.partial({ region: "us" }).expand({ rows: extracted });
 * ```
 */
export type TaskFactory<TArgs extends object | void = void, TReturn = unknown> = [TArgs] extends [
  void,
]
  ? () => TaskRef<TReturn>
  : MappableTaskFactory<TArgs & object, TReturn>;

/**
 * The trailing argument of `dag.task()`: the task's own {@link TaskSpec}.
 *
 * Every field is optional, and an unknown key is rejected, so a misspelled
 * field is an error rather than a task that quietly ignores it.
 */
export type TaskOptions = TaskSpec;

/** What a branch can run or skip: a task, or a mapped task as a whole, as in Python. */
export type BranchTarget = TaskRef | MappedTaskRef;

/**
 * A placed condition: name the task each outcome runs. `else` is optional.
 *
 * ```ts
 * dag.if(hasRows, { rows: validated }).then(loadIfReady).else(loadFallback);
 * ```
 */
export interface Condition extends Node {
  /** Airflow task ID of the deciding task. */
  readonly taskId: string;
  then(target: BranchTarget | Condition | Branch): ConditionElse;
  before(...downstream: readonly Node[]): Condition;
  after(...upstream: readonly Node[]): Condition;
}

/** What `.then(...)` returns: the other side, which a one-sided condition omits. */
export interface ConditionElse {
  else(target: BranchTarget | Condition | Branch): void;
}

/** The arguments after a decider's handler: its inputs, then its {@link TaskSpec}. */
export type DeciderArgs<TArgs extends object | void> = [TArgs] extends [void]
  ? [inputs?: undefined, spec?: TaskOptions]
  : [inputs: TaskInputs<TArgs>, spec?: TaskOptions];

/**
 * A placed multi-way branch: name each task the decider chooses between.
 *
 * ```ts
 * dag.switch(pickPath, { rows: extracted }).case(handleLong).case(handleShort);
 * ```
 */
export interface Branch extends Node {
  /** Airflow task ID of the deciding task. */
  readonly taskId: string;
  case(target: BranchTarget): Branch;
  before(...downstream: readonly Node[]): Branch;
  after(...upstream: readonly Node[]): Branch;
}

/** Per-task record a Dag retains: the reference, what runs it, and its spec. */
export type TaskRecord = {
  readonly task: TaskRef;
  readonly spec: TaskSpec;
  /** Whether this task decides which of its downstream tasks to skip. */
  readonly canSkipDownstream?: boolean;
  /** Set by `setup()` and `teardown()`; a task declared with `task()` has none. */
  readonly role?: TaskRole;
  /** Set for a sensor: its settings, with every default applied. */
  readonly sensor?: ResolvedSensorSettings;
} & TaskBody;

/** What `setup()` and `teardown()` declare a task as. */
export type TaskRole = "setup" | "teardown";

/** Internal: one loop of a Dag, keyed by its group. */
export interface LoopRecord {
  /** Group ID of the loop, including any enclosing group's prefix. */
  readonly groupId: string;
  readonly maxIterations: number;
  /** Whether the gate runs an `until` handler; without one the loop runs a fixed count. */
  readonly hasUntil: boolean;
  /** The task that runs after each iteration and decides whether another follows. */
  readonly gateTaskId: string;
}

/** What `loop()` was called with. Its gate is added once the body exists, as Python adds it. */
interface LoopDeclaration {
  readonly maxIterations: number;
  readonly until: UntilCallable<never> | undefined;
  /** What `until` is called with, as it was when `loop()` checked it. */
  readonly inputs: RecordedInputs | undefined;
  readonly gateSpec: TaskOptions;
  /** The gate's id the author gave, used as it is, or the name it takes, numbered if taken. */
  readonly gateId: { readonly given: string } | { readonly name: string };
  /** The tasks declared before `loop()`, which Python's gate numbering sees besides the body. */
  readonly declaredBefore: ReadonlySet<string>;
}

/** What the gate of a loop with no handler is called, as Python names it. */
const DEFAULT_LOOP_GATE_ID = "__loop_gate";

/** The names Python's `create_loop` gives a gate: an ASCII identifier, or its fallback. */
const LOOP_GATE_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** What a task runs: the author's handler, or an operator the runtime runs. */
type TaskBody =
  | { readonly fn: TaskFunction; readonly operator?: never }
  | { readonly fn?: never; readonly operator: Operator<never, unknown> };

interface ConditionRecord {
  whenTrue?: BranchTarget;
  whenFalse?: BranchTarget;
}

// Mirrors `SkipMixin.skip` in `task-sdk/src/airflow/sdk/bases/skipmixin.py`.
const SKIPMIXIN_XCOM_KEY = "skipmixin_key";
const SKIPMIXIN_SKIPPED = "skipped";

/**
 * Internal: skip `taskIds` of the running task's Dag run, as `SkipMixin.skip` does. The skipped
 * IDs are written first, so a downstream task that is cleared later is skipped again.
 */
export async function skipTasks(
  client: CoordinatorClient,
  taskIds: readonly string[],
): Promise<void> {
  await client.setXCom({ key: SKIPMIXIN_XCOM_KEY, value: { [SKIPMIXIN_SKIPPED]: [...taskIds] } });
  await client.skipDownstreamTasks(taskIds);
}

/**
 * Internal: what one call to a task factory recorded, by argument name.
 *
 * A {@link TaskRef} is an edge from the upstream task; anything else is a
 * constant argument.
 *
 * Recorded for the serializer that will turn a native Dag into serialized Dag
 * JSON; nothing reads them at execution time. What a running task is called
 * with comes from the supervisor's `arg_bindings`, which are derived from the
 * serialized Dag and resolved per task instance — see decision G of
 * `airflow-core/adr/lang-sdk/0007-taskflow-across-language-boundary.md`. Those
 * bindings therefore win over anything recorded here, and the two never have to
 * be reconciled: a native Dag's wiring is what produced its bindings.
 */
export type RecordedInputs = Readonly<Record<string, TaskRef | MappedTaskRef | JsonValue>>;

/**
 * Internal: how a mapped task was called. `partial` holds its fixed arguments, keyed by name, and
 * either `expand` the source of each expanded argument or `expandKwargs` the source of each
 * instance's arguments.
 */
export interface MappingRecord {
  readonly partial: RecordedInputs;
  readonly expand?: Readonly<Record<string, unknown>>;
  readonly expandKwargs?: unknown;
}

type MappingCall = Pick<MappingRecord, "expand" | "expandKwargs">;

// Assigned inside Dag's static block: gives package-internal code access to
// Dag's private state without public accessors on the class.
let taskRecordsOf: (dag: Dag) => ReadonlyMap<string, TaskRecord>;
let inputsOf: (dag: Dag) => ReadonlyMap<string, RecordedInputs>;
let mappingsOf: (dag: Dag) => ReadonlyMap<string, MappingRecord>;
let orderEdgesOf: (dag: Dag) => readonly OrderEdge[];
let labellingsOf: (dag: Dag) => readonly EdgeLabelling[];
let definedInOf: (dag: Dag) => string | undefined;
let groupsOf: (dag: Dag) => ReadonlyMap<string, TaskGroupRecord>;
let loopsOf: (dag: Dag) => ReadonlyMap<string, LoopRecord>;
let finalizeOf: (dag: Dag) => void;

/** Internal: whether `value` is a Dag built by any copy of this package. */
export function isDag(value: unknown): value is Dag {
  return hasBrand(value, "Dag");
}

/**
 * A Dag declared in TypeScript.
 *
 * Declare the tasks with `dag.task(taskId, handler)`, then call what each
 * returns to lay the Dag out:
 *
 * ```ts
 * const extract = dag.task("extract", async (): Promise<number> => 42);
 * const load = dag.task("load", async ({ rows }: { rows: number }) => {});
 * load({ rows: extract() });
 * ```
 *
 * Every task has to be called exactly once, so none can be left out of the Dag
 * by accident. A TypeScript handler for a task that a *Python* Dag declares is
 * a `TaskHandler` instead, not a task on a `Dag`.
 *
 * Constructing a Dag has no effect beyond the instance itself. Collect the ones
 * a bundle should serve on a `Bundle` and await `bundle.serve()`.
 */
export class Dag {
  /** Identifier of this Dag. */
  readonly dagId: string;
  /** Dag-level options this instance was constructed with, copied and frozen. */
  readonly spec: DagSpec;
  readonly #tasks = new Map<string, TaskRecord>();
  readonly #inputs = new Map<string, RecordedInputs>();
  readonly #mappings = new Map<string, MappingRecord>();
  // The one reference each mapped task was handed out as, checked by identity like a task's.
  readonly #mappedRefs = new Map<string, MappedTaskRef>();
  // Tasks that had a partial() taken, which only names the failure when none of them is called.
  readonly #partialOnly = new Set<string>();
  // Keyed by the two task ids, so declaring an edge twice records it once, and
  // insertion-ordered so the serialized Dag reads as written.
  readonly #orderEdges = new Map<string, OrderEdge>();
  // Every label set on an order-only edge, in the order it was set. The serializer replays them
  // the way Python writes `edge_info`. The end that set a label decides which task edges the
  // label also covers, and the label set last on an entry is the one kept.
  readonly #labellings: EdgeLabelling[] = [];
  readonly #definedIn: string | undefined;
  readonly #conditions = new Map<string, ConditionRecord>();
  readonly #branches = new Map<string, readonly BranchTarget[]>();
  // Keyed by full group ID; a group's own record holds what it declares, so
  // the tree is reconstructed by walking from the roots.
  readonly #groups = new Map<string, MutableTaskGroupRecord>();
  // The one reference each group was handed out as, so an edge endpoint can be
  // checked by identity the way a task's is.
  readonly #groupRefs = new Map<string, TaskGroupRef>();
  // Both keyed by the loop's group ID, in the order loop() was called. A loop has its record once
  // the Dag is read and its gate added.
  readonly #loopDeclarations = new Map<string, LoopDeclaration>();
  readonly #loops = new Map<string, LoopRecord>();
  // Each body task's reference to the one a loop's all() returned for it.
  readonly #allIterationRefs = new WeakMap<TaskRef | MappedTaskRef, TaskRef>();
  #finalized = false;

  static {
    taskRecordsOf = (dag) => dag.#tasks;
    inputsOf = (dag) => dag.#inputs;
    mappingsOf = (dag) => dag.#mappings;
    orderEdgesOf = (dag) => [...dag.#orderEdges.values()];
    labellingsOf = (dag) => [...dag.#labellings];
    definedInOf = (dag) => dag.#definedIn;
    groupsOf = (dag) => dag.#groups;
    loopsOf = (dag) => dag.#loops;
    finalizeOf = (dag) => dag.#finalize();
  }

  constructor(dagId: string, spec: DagSpec = {}) {
    validateDagSpec(dagId, spec);
    brand(this, "Dag");
    this.dagId = dagId;
    this.spec = freezeSpec(spec, () => `The spec for Dag "${dagId}"`);
    // `airflow-ts-pack` tags each author-owned source file with its own path
    // right before its non-import statements run, so this is the file the
    // author wrote `new Dag(...)` in — even though esbuild has since inlined
    // every module into one bundle.
    this.#definedIn = getCurrentModuleSource();
  }

  /**
   * Task IDs attached to this Dag, in attachment order. A loop's gate is attached when the Dag is
   * read, after its body is complete, so it is listed only from then on.
   */
  get taskIds(): readonly string[] {
    return [...this.#tasks.keys()];
  }

  // The handler overloads come last, here and on TaskGroupRef: when no overload matches, tsc
  // reports only the last one, so a misspelled option is reported against TaskOptions rather
  // than as a handler that is not an Operator.
  /**
   * Declare a task an operator runs, such as `triggerDagRun(spec)`. Its inputs and result are the
   * operator's own. It has no handler to take an id from, so the id is required. An operator that
   * is a sensor takes the sensor settings in its options, and they override its own `settings()`.
   */
  task<TArgs extends object | void = void, TResult = unknown>(
    taskId: string,
    operator: Operator<TArgs, TResult>,
    options?: SensorOptions,
  ): TaskFactory<TArgs, TResult>;
  task<TArgs extends object | void = void, TResult = unknown>(
    operator: Operator<TArgs, TResult>,
    options: SensorOptions,
  ): TaskFactory<TArgs, TResult>;
  /**
   * Declare a task of this Dag, and return the factory that places it.
   *
   * A handler takes one object of named arguments, and every argument in it
   * becomes an input of the returned {@link TaskFactory}; `getContext()` and
   * `getClient()` reach the runtime from inside the call, so neither is an
   * argument. The trailing options object carries this task's own
   * {@link TaskSpec}.
   *
   * ```ts
   * const extract = dag.task("extract", async () => 42);
   * const transform = dag.task(async function transform() {}); // id "transform"
   * ```
   */
  task<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  /**
   * Declare a task whose id is the handler's function name.
   *
   * `airflow-ts-pack` keeps handler names intact, so minification cannot change
   * a task id. An anonymous handler has no name to take one from, and needs
   * {@link TaskSpec.taskId} to give it one.
   */
  task<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  task<TArgs extends object | void = void, TReturn = unknown>(
    taskIdOrHandler:
      string | ((args: TArgs) => TReturn | Promise<TReturn>) | Operator<never, unknown>,
    handlerOrOptions?:
      ((args: TArgs) => TReturn | Promise<TReturn>) | Operator<never, unknown> | SensorOptions,
    maybeOptions?: SensorOptions,
  ): TaskFactory<TArgs, TReturn> {
    return this.#addTask(undefined, taskIdOrHandler, handlerOrOptions, maybeOptions);
  }

  /**
   * Declare a sensor, as Python's `@task.sensor` does: a task that calls `poke` until it reports
   * done. `poke` takes the arguments of a task function, and returns `true` or `{ done: true, value }`
   * to end the sensor, and `false` to poke again. A `value` becomes the task's `return_value` XCom.
   * The options are the task's own, plus the sensor settings.
   *
   * ```ts
   * const fileExists = async () => ((await exists(path)) ? { done: true, value: path } : false);
   * const ready = dag.sensor("wait_for_file", fileExists, {
   *   mode: "reschedule",
   *   pokeInterval: 300,
   *   timeout: 6 * 3600,
   * })();
   * ```
   *
   * In `poke` mode the sensor keeps its worker slot and sleeps between pokes. In `reschedule` mode a
   * poke that is not done ends the run, and Airflow runs the task again after `pokeInterval`. The
   * `timeout` counts from the first run, and a sensor without one uses `[sensors] default_timeout`.
   */
  sensor<TArgs extends object | void = void, TValue = unknown>(
    taskId: string,
    poke: PokeFunction<TArgs, TValue>,
    options?: SensorOptions,
  ): TaskFactory<TArgs, TValue | undefined> {
    return this.#addSensor(undefined, taskId, poke, options);
  }

  /**
   * Declare a setup task, as Python's `@setup` does: a task that prepares what the work after it
   * uses, such as a cluster. It takes the arguments of {@link Dag.task} and returns the same
   * factory. A teardown that reads its result, or runs `after` it, is paired with it.
   *
   * Every task after a setup, except a teardown, has to use the `all_success` trigger rule, and a
   * setup cannot be mapped or sit inside a loop.
   *
   * ```ts
   * const createCluster = dag.setup("create_cluster", async () => startCluster());
   * ```
   */
  setup<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  /** Declare a setup task whose id is the handler's function name. */
  setup<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  setup<TArgs extends object | void = void, TReturn = unknown>(
    taskIdOrHandler: string | ((args: TArgs) => TReturn | Promise<TReturn>),
    handlerOrOptions?: ((args: TArgs) => TReturn | Promise<TReturn>) | TaskOptions,
    maybeOptions?: TaskOptions,
  ): TaskFactory<TArgs, TReturn> {
    return this.#addTask(undefined, taskIdOrHandler, handlerOrOptions, maybeOptions, "setup");
  }

  /**
   * Declare a teardown task, as Python's `@teardown` does: a task that cleans up after the work,
   * such as deleting a cluster. It takes the arguments of {@link Dag.task} and returns the same
   * factory.
   *
   * A teardown runs once its upstream tasks are done, as long as its setup succeeded, so it runs
   * even when the work in between failed. It always uses the `all_done_setup_success` trigger
   * rule, and setting `triggerRule` on it is an error. A failed teardown does not fail the Dag run
   * unless `onFailureFailDagrun` is `true`, which only a teardown may set.
   *
   * ```ts
   * const deleteCluster = dag.teardown(
   *   "delete_cluster",
   *   async ({ clusterId }: { clusterId: string }) => stopCluster(clusterId),
   *   { onFailureFailDagrun: true },
   * );
   * deleteCluster({ clusterId }).after(queried); // clusterId comes from the setup
   * ```
   */
  teardown<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  /** Declare a teardown task whose id is the handler's function name. */
  teardown<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TReturn>;
  teardown<TArgs extends object | void = void, TReturn = unknown>(
    taskIdOrHandler: string | ((args: TArgs) => TReturn | Promise<TReturn>),
    handlerOrOptions?: ((args: TArgs) => TReturn | Promise<TReturn>) | TaskOptions,
    maybeOptions?: TaskOptions,
  ): TaskFactory<TArgs, TReturn> {
    return this.#addTask(undefined, taskIdOrHandler, handlerOrOptions, maybeOptions, "teardown");
  }

  /**
   * Declare a task whose boolean picks a branch; the side not taken is skipped.
   *
   * ```ts
   * dag.if(hasRows, { rows: validated }).then(loadIfReady).else(loadFallback);
   * dag.if(hasRows, { rows: validated }, { taskId: "has_rows", retries: 2 }).then(loadIfReady);
   * ```
   */
  if<TArgs extends object | void = void>(
    handler: (args: TArgs) => boolean | Promise<boolean>,
    ...args: DeciderArgs<NoInfer<TArgs>>
  ): Condition {
    return this.#placeCondition("dag.if", undefined, handler, args);
  }

  #placeDecider(
    groupId: string | undefined,
    handler: (args: never) => unknown,
    args: readonly unknown[],
  ): TaskRef {
    const [inputs, spec] = args as [unknown, TaskOptions | undefined];
    const factory = this.#addTask(groupId, handler, spec) as (...inputs: unknown[]) => TaskRef;
    return inputs === undefined ? factory() : factory(inputs);
  }

  #placeCondition(
    method: string,
    groupId: string | undefined,
    handler: (args: never) => boolean | Promise<boolean>,
    args: readonly unknown[],
  ): Condition {
    const condition = this.#placeDecider(groupId, handler, args) as TaskRef<boolean>;
    const taskId = condition.taskId;
    const branches: ConditionRecord = {};
    this.#conditions.set(taskId, branches);
    this.#wrapDecider(method, taskId, async (held: unknown) => {
      if (typeof held !== "boolean") {
        throw new Error(
          `Condition "${taskId}" of Dag "${this.dagId}" returned ${describeValue(held)} ` +
            "rather than a boolean, so there is no branch to take",
        );
      }
      const skipped = held ? branches.whenFalse : branches.whenTrue;
      return { skip: skipped ? [skipped.taskId] : [], result: held };
    });

    const named = new Set<"then" | "else">();
    const name = (side: "then" | "else", target: BranchTarget | Condition | Branch): void => {
      // `await` calls `then(resolve, reject)`, so a function here means the condition was awaited.
      if (typeof target === "function") {
        throw new Error(
          `${method}(...) of Dag "${this.dagId}" was awaited. It builds a branch rather than ` +
            "doing work, so there is nothing to wait for; drop the await",
        );
      }
      if (named.has(side)) {
        throw new Error(
          `Condition "${taskId}" of Dag "${this.dagId}" already has a "${side}" branch; ` +
            "a condition names each side once",
        );
      }
      this.#rejectLabel(target, `The "${side}" branch of "${taskId}"`, taskId);
      rejectAllIterations(target, "then() or else()");
      const taskRef = resolveNode(target) as BranchTarget;
      this.#validateOwnNode(taskRef, `the "${side}" branch of "${taskId}"`);
      if (!isBranchTarget(taskRef)) {
        throw new Error(
          `The "${side}" branch of Dag "${this.dagId}" condition "${taskId}" has to be a task, ` +
            "not a task group",
        );
      }
      if (side === "else" && taskRef === branches.whenTrue) {
        throw new Error(
          `Both branches of Dag "${this.dagId}" condition "${taskId}" are ` +
            `"${taskRef.taskId}", so the condition decides nothing; drop the else branch`,
        );
      }
      named.add(side);
      if (side === "then") branches.whenTrue = taskRef;
      else branches.whenFalse = taskRef;
      condition.before(taskRef);
    };

    const elseStep: ConditionElse = {
      else: (taskRef) => name("else", taskRef),
    };
    const placed: Condition = {
      dagId: this.dagId,
      taskId,
      then: (taskRef) => {
        name("then", taskRef);
        return elseStep;
      },
      ...this.#forwardEdges(condition, () => placed),
    };
    placedNodes.set(placed, condition);
    return Object.freeze(placed);
  }

  #wrapDecider(
    method: string,
    taskId: string,
    decide: (returned: unknown) => Promise<{ skip: string[]; result: unknown }>,
  ): void {
    const record = this.#tasks.get(taskId)!;
    // Only an operator task has no handler.
    if (record.fn === undefined) {
      const { label, operatorName } = record.operator;
      throw new Error(
        `A ${label ?? operatorName} task of Dag "${this.dagId}" was given to ${method}, ` +
          "which needs a handler to decide the branch with",
      );
    }
    const { task, spec, fn: inner } = record;
    const wrapped: TaskFunction = async (args) => {
      const { skip, result } = await decide(await inner(args as never));
      if (skip.length > 0) await skipTasks(getClient() as CoordinatorClient, skip);
      return result;
    };
    this.#tasks.set(taskId, { task, spec, canSkipDownstream: true, fn: wrapped });
  }

  /**
   * Declare a task that returns one of its cases; every other case is skipped.
   *
   * ```ts
   * dag.switch(pickPath, { rows: extracted }).case(handleLong).case(handleShort);
   * ```
   */
  switch<TArgs extends object | void = void>(
    handler: (args: TArgs) => BranchTarget | Promise<BranchTarget>,
    ...args: DeciderArgs<NoInfer<TArgs>>
  ): Branch {
    return this.#placeBranch("dag.switch", undefined, handler, args);
  }

  #forwardEdges<T>(ref: TaskRef, self: () => T) {
    return {
      before: (...downstream: readonly Node[]) => {
        ref.before(...downstream);
        return self();
      },
      after: (...upstream: readonly Node[]) => {
        ref.after(...upstream);
        return self();
      },
    };
  }

  #placeBranch(
    method: string,
    groupId: string | undefined,
    handler: (args: never) => BranchTarget | Promise<BranchTarget>,
    args: readonly unknown[],
  ): Branch {
    const decider = this.#placeDecider(groupId, handler, args) as TaskRef<BranchTarget>;
    const taskId = decider.taskId;
    const candidates: BranchTarget[] = [];
    this.#branches.set(taskId, candidates);
    this.#wrapDecider(method, taskId, async (chosen: unknown) => {
      const known = candidates.map((ref) => ref.taskId);
      const picked =
        isBranchTarget(chosen) && chosen.dagId === this.dagId ? chosen.taskId : undefined;
      if (picked === undefined || !known.includes(picked)) {
        throw new Error(
          `Task "${taskId}" of Dag "${this.dagId}" chose ` +
            `${isBranchTarget(chosen) ? `"${chosen.taskId}"` : describeValue(chosen)}, ` +
            `which is not one of its cases: ${known.join(", ")}`,
        );
      }
      return { skip: known.filter((id) => id !== picked), result: picked };
    });

    const branch: Branch = {
      dagId: this.dagId,
      taskId,
      case: (taskRef) => {
        this.#rejectLabel(taskRef, `A case of "${taskId}"`, taskId);
        rejectAllIterations(taskRef, "case()");
        this.#validateOwnNode(taskRef, `a case of "${taskId}"`);
        if (!isBranchTarget(taskRef)) {
          throw new Error(
            `A case of Dag "${this.dagId}" branch "${taskId}" has to be a task, not a task group`,
          );
        }
        if (candidates.some((candidate) => candidate.taskId === taskRef.taskId)) {
          throw new Error(
            `Dag "${this.dagId}" branch "${taskId}" lists "${taskRef.taskId}" twice; ` +
              "each case names a different task",
          );
        }
        candidates.push(taskRef);
        decider.before(taskRef);
        return branch;
      },
      ...this.#forwardEdges(decider, () => branch),
    };
    placedNodes.set(branch, decider);
    return Object.freeze(branch);
  }

  /**
   * Declare a task group of this Dag.
   *
   * The group prefixes the id of everything declared in it, unless
   * {@link TaskGroupOptions.prefixGroupId} turns that off, and stands at
   * either end of an order-only edge in its own right.
   *
   * ```ts
   * const staging = dag.taskGroup("staging"); // tasks "staging.<id>"
   * const checks = dag.taskGroup("checks", { prefixGroupId: false }); // ids as written
   * ```
   */
  taskGroup(groupId: string, options?: TaskGroupOptions): TaskGroupRef {
    return this.#addGroup(undefined, groupId, options);
  }

  #addSensor<TArgs extends object | void, TValue>(
    groupId: string | undefined,
    taskId: string,
    poke: PokeFunction<TArgs, TValue>,
    options?: SensorOptions,
  ): TaskFactory<TArgs, TValue | undefined> {
    // Only a poke function can be the body, so `sensor(poke)` and `sensor(operator)` are errors.
    if (typeof taskId !== "string" || typeof poke !== "function") {
      throw new Error(
        `A sensor of Dag "${this.dagId}" needs an id and a poke function: dag.sensor("my_sensor", poke)`,
      );
    }
    return this.#addTask<TArgs, TValue | undefined>(
      groupId,
      taskId,
      poke as unknown as (args: TArgs) => Promise<TValue | undefined>,
      options,
      undefined,
      true,
    );
  }

  /**
   * The settings of the task being added, when it is a sensor: one `dag.sensor` declares, or an
   * operator class that extends `BaseSensor`. The sensor settings in `given` are checked here, and
   * on a task that is not a sensor they are an error.
   */
  #sensorOf(
    taskId: string,
    operator: Operator<never, unknown> | undefined,
    declaredSensor: boolean,
    given: SensorSettings,
  ): ResolvedSensorSettings | undefined {
    const label = `Dag "${this.dagId}" task "${taskId}"`;
    if (declaredSensor) return resolveSensorSettings(label, given);
    // The class is only known from an instance, which is made here once and not kept.
    const instance = operator?.lifecycle?.create();
    if (instance instanceof BaseSensor) {
      return resolveSensorSettings(label, instance.settings(), given);
    }
    const stray = Object.entries(given).find(([, value]) => value !== undefined);
    if (stray !== undefined) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" is not a sensor, so it takes no sensor setting ` +
          `"${stray[0]}"`,
      );
    }
    return undefined;
  }

  #addTask<TArgs extends object | void, TReturn>(
    groupId: string | undefined,
    taskIdOrHandler:
      string | ((args: TArgs) => TReturn | Promise<TReturn>) | Operator<never, unknown>,
    handlerOrOptions?:
      ((args: TArgs) => TReturn | Promise<TReturn>) | Operator<never, unknown> | SensorOptions,
    maybeOptions?: SensorOptions,
    role?: TaskRole,
    declaredSensor = false,
  ): TaskFactory<TArgs, TReturn> {
    const idGiven = typeof taskIdOrHandler === "string";
    const body = idGiven ? handlerOrOptions : taskIdOrHandler;
    const operator = isOperator(body) ? body : undefined;
    if (operator !== undefined && !isOwnOperator(operator)) {
      throw new Error(
        `A ${operator.label ?? operator.operatorName} task of Dag "${this.dagId}" ${DUPLICATE_COPY_HINT}`,
      );
    }
    const handler = body as (args: TArgs) => TReturn | Promise<TReturn>;
    const given = idGiven ? maybeOptions : (handlerOrOptions as SensorOptions | undefined);
    // Defaulted only when absent: an explicit `null` is a bad spec, not an
    // omitted one, and #taskSpecOf is what reports it.
    const options = given === undefined ? {} : given;
    const specTaskId =
      isPlainRecord(options) && typeof options.taskId === "string" ? options.taskId : undefined;
    // Two ids for one task disagree silently otherwise: the positional one
    // wins and the spec's is dropped without a word.
    if (idGiven && specTaskId !== undefined) {
      throw new Error(
        `Task "${taskIdOrHandler as string}" of Dag "${this.dagId}" also carries taskId ` +
          `"${specTaskId}" in its spec; give the id once, either positionally or in the spec`,
      );
    }
    const defaulted = idGiven ? undefined : (specTaskId ?? readFunctionName(handler));
    const declared = idGiven ? (taskIdOrHandler as string) : defaulted;
    if (declared === undefined && operator?.requiresTaskId) {
      throw new Error(
        `A ${operator.label ?? operator.operatorName} task of Dag "${this.dagId}" has no taskId; ` +
          `name it with ${operator.taskIdExample ?? 'dag.task("my_task", operator)'}`,
      );
    }
    if (declared === undefined) {
      throw new Error(
        `A task of Dag "${this.dagId}" has no id: its handler has no name to take one from. ` +
          'Pass an id — dag.task("my_task", handler) — or give the handler a name. A bundler ' +
          "that drops function names also lands here; airflow-ts-pack keeps them.",
      );
    }
    // A name Airflow would reject is worth catching where it was taken, not in
    // the server's answer: `fn.bind(...)` names itself "bound extract", and a
    // method can be named anything at all.
    if (defaulted !== undefined && !TASK_ID_CHARACTERS.test(defaulted)) {
      throw new Error(
        `A task of Dag "${this.dagId}" would take the id "${defaulted}" from its handler's name, ` +
          "which Airflow does not accept; give it an id of letters, digits, dashes, dots and " +
          'underscores — dag.task("my_task", handler)',
      );
    }
    if (declared.includes(GROUP_SEPARATOR)) {
      // The separator is what joins a group to what it holds, so a task id
      // carrying one would name a group that does not exist.
      throw new Error(
        `Task ID "${declared}" of Dag "${this.dagId}" cannot contain "${GROUP_SEPARATOR}"; ` +
          "declare a task group with taskGroup(...) and the prefix is added for you",
      );
    }
    const taskId = this.#childId(groupId, declared);
    if (operator === undefined && typeof handler !== "function") {
      throw new Error(`handler for Dag "${this.dagId}" task "${taskId}" must be a function`);
    }
    // TypeScript already says so, but a plain-JavaScript author lands here
    // with the argument list Python would take.
    if (operator === undefined && handler.length > 1) {
      throw new Error(
        `Handler for Dag "${this.dagId}" task "${taskId}" declares ${handler.length} parameters; ` +
          "a handler takes one object of named arguments — async ({ rows, region }) => ...",
      );
    }
    // A task added after the Dag was read could no longer be wired into it, and
    // would sit in the Dag unplaced and unreported.
    if (this.#finalized) {
      throw new Error(
        `Task "${taskId}" cannot be added to Dag "${this.dagId}" after the Dag was read; ` +
          "declare every task while the module is loading",
      );
    }
    if (role !== undefined && operator !== undefined) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" is declared with ${role}(), which takes a handler, ` +
          `not an operator; declare the operator with task()`,
      );
    }
    // Sensor settings are not task options, so they are split off before the spec reads the rest.
    const split = isPlainRecord(options) ? splitSensorOptions(options) : undefined;
    const sensor = this.#sensorOf(taskId, operator, declaredSensor, split?.settings ?? {});
    const declaredSpec = this.#taskSpecOf(taskId, (split?.taskOptions ?? options) as TaskOptions);
    const spec = this.#applyRole(taskId, declaredSpec, role);
    const unsupported = operator?.unsupportedOptions;
    const unapplied = unsupported?.names.find((name) => declaredSpec[name] !== undefined);
    if (unsupported !== undefined && unapplied !== undefined) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" is a ${operator!.label ?? operator!.operatorName} ` +
          `task, which does not apply ${unapplied}: ${unsupported.reason}`,
      );
    }
    if (
      operator?.executionTimeoutAlternative !== undefined &&
      spec.executionTimeout !== undefined
    ) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" is a ${operator.label ?? operator.operatorName} ` +
          "task, which does not enforce executionTimeout; use " +
          `${operator.executionTimeoutAlternative} instead`,
      );
    }
    this.#reserveNodeId(taskId, "Task");
    const task = this.#createTaskRef(taskId);
    if (groupId !== undefined) this.#groups.get(groupId)!.taskIds.push(taskId);
    // The runtime dispatches every handler through one instantiation, as it
    // does a registered TaskHandler.
    const runs: TaskBody & { readonly canSkipDownstream?: boolean } = operator
      ? { operator, canSkipDownstream: operator.canSkipDownstream }
      : { fn: handler as unknown as TaskFunction };
    this.#tasks.set(taskId, {
      task,
      ...runs,
      ...(role !== undefined && { role }),
      ...(sensor !== undefined && { sensor }),
      spec: freezeSpec(spec, () => `The spec for Dag "${this.dagId}" task "${taskId}"`),
    });
    const factory = ((...inputs: unknown[]) => {
      // TypeScript already says so, but from plain JavaScript a second
      // argument would be dropped without a word.
      if (inputs.length > 1) {
        throw new Error(
          `Task "${taskId}" of Dag "${this.dagId}" was given ${inputs.length} arguments; ` +
            "it takes one object naming its inputs: myTask({ rows, region })",
        );
      }
      if (operator?.takesNoInputs && inputs[0] !== undefined) {
        throw new Error(
          `Task "${taskId}" of Dag "${this.dagId}" is a ` +
            `${operator.label ?? operator.operatorName} task, which takes no inputs`,
        );
      }
      // An operator that took its arguments when it was built wires them here.
      this.#wire(taskId, operator?.boundInputs ?? inputs[0]);
      return task;
    }) as unknown as TaskFactory<TArgs, TReturn>;
    // Each of the three is the task's one call, so a mapped task is never also called plainly.
    const assertMappable = (): void => {
      if (role !== undefined) {
        throw new Error(
          `Task "${taskId}" of Dag "${this.dagId}" is a ${role} task, which cannot be mapped`,
        );
      }
      if (operator !== undefined) {
        throw new Error(
          `Task "${taskId}" of Dag "${this.dagId}" is a ${operator.label ?? operator.operatorName} ` +
            "task, which cannot be mapped",
        );
      }
    };
    const mapped = (partial: Record<string, unknown> | undefined, how: MappingCall) => {
      assertMappable();
      return this.#wireMapped(taskId, task, partial, how);
    };
    const expanders = (partial?: Record<string, unknown>) => ({
      expand: (inputs: unknown) =>
        mapped(partial, { expand: this.#checkExpandInputs(taskId, inputs) }),
      expandKwargs: (source: unknown) => mapped(partial, { expandKwargs: source }),
    });
    return Object.assign(factory, {
      ...expanders(),
      partial: (inputs: unknown) => {
        assertMappable();
        if (!isPlainRecord(inputs) || isReferenceLike(inputs)) {
          throw new Error(
            `partial() of task "${taskId}" of Dag "${this.dagId}" takes one object naming its inputs`,
          );
        }
        // Only expanding it calls the task, so a partial() that is never expanded is reported
        // when the Dag is read.
        this.#partialOnly.add(taskId);
        return Object.freeze(expanders(inputs));
      },
    });
  }

  #checkExpandInputs(taskId: string, inputs: unknown): Record<string, unknown> {
    if (!isPlainRecord(inputs) || isReferenceLike(inputs)) {
      throw new Error(
        `expand() of task "${taskId}" of Dag "${this.dagId}" takes one object naming the ` +
          "arguments it expands over: myTask.expand({ path: files })",
      );
    }
    if (Object.keys(inputs).length === 0) {
      throw new Error(
        `expand() of task "${taskId}" of Dag "${this.dagId}" names no argument to expand over`,
      );
    }
    return inputs;
  }

  #wireMapped(
    taskId: string,
    task: TaskRef,
    partial: Record<string, unknown> | undefined,
    how: MappingCall,
  ): MappedTaskRef {
    this.#assertCallable(taskId);
    const fixed = this.#checkInputs(taskId, partial ?? {});
    let readsUpstream = false;
    for (const [key, value] of Object.entries(how.expand ?? {})) {
      if (Object.hasOwn(fixed, key)) {
        throw new Error(
          `Input "${key}" of task "${taskId}" is given by both partial() and expand(); give it once`,
        );
      }
      readsUpstream =
        this.#checkExpandSource(taskId, `Input "${key}"`, value, "expand", fixed) || readsUpstream;
    }
    if (how.expandKwargs !== undefined) {
      readsUpstream = this.#checkExpandSource(
        taskId,
        "expandKwargs()",
        how.expandKwargs,
        "expandKwargs",
        fixed,
      );
    }
    // Python rejects it the same way: the task would run even when what it expands over is missing.
    if (readsUpstream && this.#tasks.get(taskId)?.spec.triggerRule === "always") {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" expands over another task's output, which is not ` +
          "allowed with trigger rule 'always': it would run even when that task failed and left " +
          "nothing to expand over",
      );
    }
    this.#inputs.set(taskId, fixed);
    this.#mappings.set(taskId, { partial: fixed, ...how });
    const mappedRef: MappedTaskRef = makeMappedTaskRef({
      dagId: this.dagId,
      taskId,
      before: (...downstream: readonly Node[]) => {
        task.before(...downstream);
        return mappedRef;
      },
      after: (...upstream: readonly Node[]) => {
        task.after(...upstream);
        return mappedRef;
      },
    });
    this.#mappedRefs.set(taskId, mappedRef);
    return Object.freeze(mappedRef);
  }

  /** Check one expand source, and report whether it reads another task's output. */
  #checkExpandSource(
    taskId: string,
    what: string,
    value: unknown,
    method: "expand" | "expandKwargs",
    partial: RecordedInputs,
  ): boolean {
    const node = getSourceNode(value);
    if (node !== undefined) {
      for (const ref of getSourceRefs(node)) {
        if (ref.dagId !== this.dagId) {
          throw new Error(
            `${what} of task "${taskId}" comes from Dag "${ref.dagId}", not "${this.dagId}"`,
          );
        }
        if (this.#getHandedOut(ref.owner as Node, ref.taskId) !== ref.owner) {
          throw new Error(
            `${what} of task "${taskId}" was not returned by this Dag's "${ref.taskId}"; it comes ` +
              `from another Dag object with the same ID, or ${DUPLICATE_COPY_HINT}`,
          );
        }
      }
      return true;
    }
    if (typeof value === "object" && value !== null && allIterationReads.has(value)) {
      throw new Error(
        `${what} of task "${taskId}" of Dag "${this.dagId}" is a loop's all(), whose sequence no ` +
          "expand can read; only a task of the same loop can expand over a body task's output",
      );
    }
    const items: readonly unknown[] = Array.isArray(value) ? value : [];
    const hasElements =
      method === "expand"
        ? Array.isArray(value) || (isPlainRecord(value) && !isReferenceLike(value))
        : Array.isArray(value) &&
          items.every((item) => isPlainRecord(item) && !isReferenceLike(item));
    if (!hasElements) {
      throw new Error(
        `${what} of task "${taskId}" of Dag "${this.dagId}" has no elements to expand over; give ` +
          (method === "expand"
            ? "it a list, a record, a task's reference, or a map(), zip() or concat() result"
            : "it a list of objects, each one instance's arguments, a task's reference, or a map() result"),
      );
    }
    const nested = findNestedTaskRef(value, new WeakSet());
    if (nested) {
      throw new Error(
        `${what} of task "${taskId}" holds a reference to "${nested.taskId}" inside a literal ` +
          "value, which no instance can read; expand over that task's reference instead",
      );
    }
    if (method === "expandKwargs") {
      const overlap = items
        .flatMap((item) => Object.keys(item as object))
        .find((key) => Object.hasOwn(partial, key));
      if (overlap !== undefined) {
        throw new Error(
          `${what} of task "${taskId}" gives "${overlap}", which partial() already sets`,
        );
      }
    }
    return false;
  }

  // TypeScript is bypassable — from plain JavaScript, or an `as TaskSpec` cast
  // — so an unknown key is rejected rather than silently ignored.
  #taskSpecOf(taskId: string, options: TaskOptions): TaskSpec {
    const value: unknown = options;
    if (!isPlainRecord(value)) {
      throw new Error(`spec for Dag "${this.dagId}" task "${taskId}" must be an object`);
    }
    const spec: Record<string, unknown> = {};
    for (const key of Reflect.ownKeys(value)) {
      if (key === "mapIndexTemplate") {
        throw new Error(
          `mapIndexTemplate in the spec for Dag "${this.dagId}" task "${taskId}" is no longer ` +
            "an option, since nothing renders its Jinja template; label an instance from its " +
            "handler with getClient().setRenderedMapIndex(label)",
        );
      }
      if (typeof key !== "string" || !TASK_SPEC_KEYS.has(key)) {
        throw new Error(
          `Unknown option "${String(key)}" in the spec for Dag "${this.dagId}" task "${taskId}"`,
        );
      }
      spec[key] = value[key];
    }
    rejectBlankQueue(spec["queue"], `Dag "${this.dagId}" task "${taskId}"`);
    rejectUnknownRules(spec, `Dag "${this.dagId}" task "${taskId}"`);
    checkParams(`task "${taskId}" of Dag "${this.dagId}"`, spec["params"]);
    checkRetryPolicy(`Dag "${this.dagId}" task "${taskId}"`, spec["retryPolicy"], true);
    checkTaskCallbacks(`Dag "${this.dagId}" task "${taskId}"`, spec);
    checkExecutorConfig(`task "${taskId}" of Dag "${this.dagId}"`, spec["executorConfig"]);
    checkTaskAssets(`task "${taskId}" of Dag "${this.dagId}"`, spec);
    return spec as TaskSpec;
  }

  // Python's setter rejects `on_failure_fail_dagrun` on a task that is not a teardown, and
  // documents the teardown's trigger rule as not configurable.
  #applyRole(taskId: string, spec: TaskSpec, role: TaskRole | undefined): TaskSpec {
    if (role !== "teardown") {
      if (spec.onFailureFailDagrun === true) {
        throw new Error(
          `Task "${taskId}" of Dag "${this.dagId}" sets onFailureFailDagrun but is not a teardown; ` +
            "only teardown() accepts it",
        );
      }
      return spec;
    }
    if (spec.triggerRule !== undefined) {
      throw new Error(
        `Teardown "${taskId}" of Dag "${this.dagId}" sets triggerRule; a teardown always runs ` +
          "with all_done_setup_success",
      );
    }
    return { ...spec, triggerRule: "all_done_setup_success" };
  }

  #addGroup(
    parentGroupId: string | undefined,
    groupId: string,
    options: TaskGroupOptions = {},
  ): TaskGroupRef {
    if (typeof groupId !== "string" || groupId.length === 0) {
      throw new Error(`A task group of Dag "${this.dagId}" must have a non-empty ID`);
    }
    if (groupId.includes(GROUP_SEPARATOR)) {
      // The separator is what joins a group to what it holds, so one inside an
      // ID would make the resulting task id ambiguous.
      throw new Error(
        `Task group ID "${groupId}" of Dag "${this.dagId}" cannot contain ` +
          `"${GROUP_SEPARATOR}"; nest groups with taskGroup(...) instead`,
      );
    }
    // Python's validate_group_key. The length is in code points, as Python's
    // len() counts, not in UTF-16 units.
    const length = [...groupId].length;
    if (length > GROUP_ID_MAX_LENGTH) {
      throw new Error(
        `Task group ID "${groupId}" of Dag "${this.dagId}" has ${length} characters; ` +
          `at most ${GROUP_ID_MAX_LENGTH} are allowed`,
      );
    }
    if (!GROUP_ID_CHARACTERS.test(groupId)) {
      throw new Error(
        `Task group ID "${groupId}" of Dag "${this.dagId}" has to be made of letters, digits, ` +
          "dashes and underscores",
      );
    }
    const { prefixGroupId, ...fields } = this.#groupOptionsOf(groupId, options);
    if (this.#finalized) {
      throw new Error(
        `Task group "${groupId}" cannot be added to Dag "${this.dagId}" after the Dag was read; ` +
          "declare every group while the module is loading",
      );
    }
    const fullId = this.#childId(parentGroupId, groupId);
    this.#reserveNodeId(fullId, "Task group");
    this.#groups.set(fullId, {
      groupId: fullId,
      ...(parentGroupId !== undefined && { parentGroupId }),
      prefixGroupId,
      ...fields,
      taskIds: [],
      childGroupIds: [],
    });
    if (parentGroupId !== undefined) this.#groups.get(parentGroupId)!.childGroupIds.push(fullId);
    const group = this.#createTaskGroupRef(fullId);
    this.#groupRefs.set(fullId, group);
    return group;
  }

  // TypeScript is bypassable, as for #taskSpecOf, so a misspelled or mistyped
  // option is rejected rather than read as the default. An option set to
  // undefined counts as unset, as it does in a task spec.
  #groupOptionsOf(
    groupId: string,
    options: TaskGroupOptions,
  ): Omit<TaskGroupOptions, "prefixGroupId"> & { readonly prefixGroupId: boolean } {
    const value: unknown = options;
    const owner = `for Dag "${this.dagId}" task group "${groupId}"`;
    if (!isPlainRecord(value)) {
      throw new Error(`options ${owner} must be an object`);
    }
    const checked: Record<string, unknown> = { prefixGroupId: true };
    for (const key of Reflect.ownKeys(value)) {
      if (typeof key !== "string" || (key !== "prefixGroupId" && !GROUP_TEXT_OPTIONS.has(key))) {
        throw new Error(`Unknown option "${String(key)}" ${owner}`);
      }
      const given = value[key];
      if (given === undefined) continue;
      if (key === "prefixGroupId" && typeof given !== "boolean") {
        throw new Error(`prefixGroupId ${owner} must be a boolean`);
      }
      if (key !== "prefixGroupId" && typeof given !== "string") {
        throw new Error(`${key} ${owner} must be a string`);
      }
      checked[key] = given;
    }
    return checked as Omit<TaskGroupOptions, "prefixGroupId"> & { readonly prefixGroupId: boolean };
  }

  // Python's TaskGroup.child_id: a group adds its ID in front of what it holds
  // only when prefixGroupId is on, and a nested group's ID is built the same way.
  #childId(groupId: string | undefined, id: string): string {
    if (groupId === undefined || !this.#groups.get(groupId)!.prefixGroupId) return id;
    return `${groupId}${GROUP_SEPARATOR}${id}`;
  }

  // Tasks and groups share one namespace, as they do in Python: a serialized
  // Dag addresses both by a bare ID, so `dag.task("x")` and `dag.taskGroup("x")`
  // cannot both exist. A group's join node IDs are in it too, since edge labels
  // at a group end are keyed by them.
  #reserveNodeId(id: string, kind: "Task" | "Task group"): void {
    if (this.#tasks.has(id) || this.#groups.has(id)) {
      throw new Error(`${kind} "${id}" is already registered for Dag "${this.dagId}"`);
    }
    for (const suffix of JOIN_SUFFIXES) {
      const groupId = id.endsWith(suffix) ? id.slice(0, -suffix.length) : undefined;
      if (groupId !== undefined && this.#groups.has(groupId)) {
        throw new Error(
          `${kind} "${id}" of Dag "${this.dagId}" takes the ID of a join node of task group ` +
            `"${groupId}"; pick another ID`,
        );
      }
    }
  }

  #createTaskGroupRef(groupId: string): TaskGroupRef {
    const group: TaskGroupRef = {
      dagId: this.dagId,
      groupId,
      task: <TArgs extends object | void, TReturn>(
        taskIdOrHandler:
          string | ((args: TArgs) => TReturn | Promise<TReturn>) | Operator<never, unknown>,
        handlerOrOptions?:
          ((args: TArgs) => TReturn | Promise<TReturn>) | Operator<never, unknown> | SensorOptions,
        maybeOptions?: SensorOptions,
      ) => this.#addTask<TArgs, TReturn>(groupId, taskIdOrHandler, handlerOrOptions, maybeOptions),
      sensor: <TArgs extends object | void, TValue>(
        taskId: string,
        poke: PokeFunction<TArgs, TValue>,
        options?: SensorOptions,
      ) => this.#addSensor<TArgs, TValue>(groupId, taskId, poke, options),
      setup: <TArgs extends object | void, TReturn>(
        taskIdOrHandler: string | ((args: TArgs) => TReturn | Promise<TReturn>),
        handlerOrOptions?: ((args: TArgs) => TReturn | Promise<TReturn>) | TaskOptions,
        maybeOptions?: TaskOptions,
      ) =>
        this.#addTask<TArgs, TReturn>(
          groupId,
          taskIdOrHandler,
          handlerOrOptions,
          maybeOptions,
          "setup",
        ),
      teardown: <TArgs extends object | void, TReturn>(
        taskIdOrHandler: string | ((args: TArgs) => TReturn | Promise<TReturn>),
        handlerOrOptions?: ((args: TArgs) => TReturn | Promise<TReturn>) | TaskOptions,
        maybeOptions?: TaskOptions,
      ) =>
        this.#addTask<TArgs, TReturn>(
          groupId,
          taskIdOrHandler,
          handlerOrOptions,
          maybeOptions,
          "teardown",
        ),
      taskGroup: (childId: string, options?: TaskGroupOptions) =>
        this.#addGroup(groupId, childId, options),
      if: (handler: (args: never) => boolean | Promise<boolean>, ...args: readonly unknown[]) =>
        this.#placeCondition(`taskGroup("${groupId}").if`, groupId, handler, args),
      switch: (
        handler: (args: never) => BranchTarget | Promise<BranchTarget>,
        ...args: readonly unknown[]
      ) => this.#placeBranch(`taskGroup("${groupId}").switch`, groupId, handler, args),
      loop: (...args: readonly unknown[]) => this.#placeLoop(group, args),
      before: (...downstream) => {
        for (const other of downstream) this.#addOrderEdge(group, other, "before");
        return group;
      },
      after: (...upstream) => {
        for (const other of upstream) this.#addOrderEdge(other, group, "after");
        return group;
      },
    } as TaskGroupRef;
    brand(group, "TaskGroupRef");
    return Object.freeze(group);
  }

  #placeLoop(group: TaskGroupRef, args: readonly unknown[]): LoopRef {
    const { groupId } = group;
    const label = `Loop "${groupId}" of Dag "${this.dagId}"`;
    if (this.#finalized) {
      throw new Error(
        `${label} was declared after the Dag was read; declare every loop while the module is ` +
          "loading",
      );
    }
    if (this.#loopDeclarations.has(groupId)) {
      throw new Error(`${label} was already declared; call loop() once per task group`);
    }
    const [first] = args;
    const until = typeof first === "function" ? (first as UntilCallable<never>) : undefined;
    const expected = until === undefined ? 1 : 3;
    // TypeScript already says so, but from plain JavaScript a dropped argument would leave the
    // gate without the inputs or the bound it was meant to have.
    if (args.length !== expected) {
      throw new Error(
        until === undefined
          ? `${label} takes either loop({ maxIterations }) or loop(until, inputs, ` +
              `{ maxIterations }), not ${args.length} arguments of which the first is ` +
              describeValue(first)
          : `${label} takes loop(until, inputs, { maxIterations }), not ${args.length} arguments`,
      );
    }
    const options: unknown = args[expected - 1];
    if (!isPlainRecord(options)) {
      throw new Error(`The options of ${label} must be an object holding maxIterations`);
    }
    const { maxIterations, ...gateSpec } = options;
    if (
      typeof maxIterations !== "number" ||
      !Number.isSafeInteger(maxIterations) ||
      maxIterations <= 0
    ) {
      throw new Error(
        `maxIterations of ${label} must be a positive integer, not ${describeValue(maxIterations)}`,
      );
    }
    for (const key of LOOP_GATE_REJECTED_OPTIONS) {
      if (gateSpec[key] !== undefined) {
        throw new Error(
          `The options of ${label} cannot set ${key}: it would change when the gate runs, and the ` +
            "gate has to run after every iteration",
        );
      }
    }
    // The gate is named after its handler, as a task is, and Python's fallback stands in for a
    // handler that has no name Airflow accepts, or for no handler at all. A `taskId` the author
    // gave is used as it is, so a clash with it is theirs to fix.
    const named = readFunctionName(until);
    const givenId = gateSpec["taskId"];
    const gateId: LoopDeclaration["gateId"] =
      typeof givenId === "string"
        ? { given: givenId }
        : {
            name: named !== undefined && LOOP_GATE_NAME.test(named) ? named : DEFAULT_LOOP_GATE_ID,
          };
    // Checked now, so a mistake in them is reported at this call rather than when the Dag is read.
    const shownId = this.#childId(groupId, "given" in gateId ? gateId.given : gateId.name);
    this.#applyRole(shownId, this.#taskSpecOf(shownId, gateSpec as TaskOptions), undefined);
    const inputs =
      until === undefined
        ? undefined
        : this.#checkInputs(shownId, this.#inputsByName(shownId, args[1]));
    this.#loopDeclarations.set(groupId, {
      maxIterations,
      until,
      inputs,
      gateSpec: gateSpec as TaskOptions,
      gateId,
      declaredBefore: new Set(this.#tasks.keys()),
    });
    const placed: LoopRef = {
      dagId: this.dagId,
      groupId,
      all: ((task: unknown) => this.#readAllIterations(groupId, task)) as LoopRef["all"],
      before: (...downstream) => {
        group.before(...downstream);
        return placed;
      },
      after: (...upstream) => {
        group.after(...upstream);
        return placed;
      },
    };
    placedNodes.set(placed, group);
    return Object.freeze(placed);
  }

  /**
   * Add each loop's gate after its body, as Python's `create_loop` does once the body exists. A
   * gate numbered as `get_unique_task_id` numbers it counts what Python's would have seen: the tasks
   * declared before `loop()`, the body, and the gates of the loops declared earlier.
   */
  #addLoopGates(): void {
    for (const [groupId, loop] of this.#loopDeclarations) {
      // Added on an earlier read that failed a later check.
      if (this.#loops.has(groupId)) continue;
      const { until, gateSpec, gateId } = loop;
      const gate = createLoopGate(until);
      let gateTask: TaskRef;
      try {
        let factory;
        if ("given" in gateId) {
          factory = this.#addTask(groupId, gate, gateSpec);
        } else {
          const gateTaskIds = new Set([...this.#loops.values()].map((other) => other.gateTaskId));
          const seen = (id: string) =>
            loop.declaredBefore.has(id) ||
            gateTaskIds.has(id) ||
            this.#findEnclosingLoop(id) === groupId;
          const taskId = this.#getUniqueGateId(groupId, gateId.name, seen);
          factory = this.#addTask(groupId, taskId, gate, gateSpec);
        }
        // The inputs were checked when loop() was called, so wiring cannot fail once the gate is
        // registered and leave it half added.
        gateTask = (factory as (inputs?: unknown) => TaskRef)(loop.inputs);
      } catch (err) {
        throw new Error(`The gate of Loop "${groupId}" cannot be added: ` + errorMessage(err), {
          cause: err,
        });
      }
      this.#loops.set(
        groupId,
        Object.freeze({
          groupId,
          maxIterations: loop.maxIterations,
          hasUntil: until !== undefined,
          gateTaskId: gateTask.taskId,
        }),
      );
    }
  }

  /**
   * `taskId`, or `taskId__N` with N one past the highest in use when a task `seen` of `groupId`
   * already has it, as Python's `get_unique_task_id` names the gate of a loop.
   */
  #getUniqueGateId(groupId: string, taskId: string, seen: (id: string) => boolean): string {
    const taken = [...this.#tasks.keys()].filter(seen);
    const fullId = this.#childId(groupId, taskId);
    if (!taken.includes(fullId)) return taskId;
    const numbered = /__\d+$/;
    const stem = fullId.replace(numbered, "");
    const numbers = taken.flatMap((id) => {
      const rest = id.startsWith(`${stem}__`) ? id.slice(stem.length + 2) : "";
      return /^\d+$/.test(rest) ? [Number(rest)] : [];
    });
    return `${taskId.replace(numbered, "")}__${Math.max(0, ...numbers) + 1}`;
  }

  /** The loop holding `nodeId`, a task or a group nested in the loop, if any. */
  #findEnclosingLoop(nodeId: string): string | undefined {
    if (this.#loopDeclarations.size === 0) return undefined;
    let groupId = this.#groups.has(nodeId)
      ? this.#groups.get(nodeId)!.parentGroupId
      : this.#findTaskGroupId(nodeId);
    while (groupId !== undefined) {
      if (this.#loopDeclarations.has(groupId)) return groupId;
      groupId = this.#groups.get(groupId)!.parentGroupId;
    }
    return undefined;
  }

  #findTaskGroupId(taskId: string): string | undefined {
    for (const group of this.#groups.values()) {
      if (group.taskIds.includes(taskId)) return group.groupId;
    }
    return undefined;
  }

  #checkLoops(): void {
    this.#checkLoopReads();
    if (this.#loops.size === 0) return;
    for (const { groupId } of this.#loops.values()) {
      const outer = this.#findEnclosingLoop(groupId);
      if (outer !== undefined) {
        throw new Error(
          `Loop "${groupId}" of Dag "${this.dagId}" is inside loop "${outer}"; ` +
            "a loop cannot be nested in another",
        );
      }
    }
    for (const { upstream, downstream } of this.#orderEdges.values()) {
      const loop = this.#findEnclosingLoop(upstream);
      if (loop === undefined || this.#findEnclosingLoop(downstream) === loop) continue;
      throw new Error(
        `"${upstream}" of Dag "${this.dagId}" is in loop "${loop}", so an edge from it to ` +
          `"${downstream}" would run "${downstream}" after one iteration rather than after the ` +
          `loop; order the loop itself through the reference loop() returned for "${loop}"`,
      );
    }
    const { loopTerminals, downstreamTaskIds } = buildDagGraph(this);
    for (const { groupId, gateTaskId } of this.#loops.values()) {
      const found = loopTerminals.get(groupId) ?? [];
      if (found.length !== 1) {
        throw new Error(
          `The body of loop "${groupId}" of Dag "${this.dagId}" has to end in exactly one task, ` +
            "whose result is the iteration's answer, but " +
            (found.length === 0
              ? this.#describeEmptyEnd(groupId, gateTaskId, downstreamTaskIds)
              : `${found.map((id) => `"${id}"`).join(", ")} all end it`),
        );
      }
    }
    for (const { groupId, gateTaskId } of this.#loops.values()) {
      const cycle = findCycleThrough(downstreamTaskIds, gateTaskId);
      if (cycle !== undefined) {
        throw new Error(
          `Loop "${groupId}" of Dag "${this.dagId}" would wait for itself: ${formatPath(cycle)}. ` +
            "A task downstream of the loop runs after its last iteration, so no body task can " +
            "depend on it",
        );
      }
    }
  }

  /** Why a loop body has no task that ends it: it holds none, or its tasks wait for each other. */
  #describeEmptyEnd(
    groupId: string,
    gateTaskId: string,
    downstreamTaskIds: ReadonlyMap<string, ReadonlySet<string>>,
  ): string {
    const cycle = [...this.#tasks.keys()]
      .filter((id) => id !== gateTaskId && this.#findEnclosingLoop(id) === groupId)
      .map((id) => findCycleThrough(downstreamTaskIds, id))
      .find((path) => path !== undefined);
    return cycle === undefined
      ? "it holds no task"
      : `its tasks wait for each other: ${formatPath(cycle)}`;
  }

  /**
   * Reject a read of a loop task that core cannot serve: one iteration's value from outside the loop,
   * where only every iteration's is served, and every iteration's value from inside the loop.
   */
  #checkLoopReads(): void {
    for (const [taskId, inputs] of this.#inputs) {
      const ownLoop = this.#findEnclosingLoop(taskId);
      for (const [name, value] of Object.entries(inputs)) {
        if (!isTaskRef(value) && !isMappedTaskRef(value)) continue;
        const producer = value.taskId;
        const loop = this.#findEnclosingLoop(producer);
        const label = `Input "${name}" of task "${taskId}" of Dag "${this.dagId}"`;
        if (allIterationReads.has(value)) {
          if (loop === ownLoop) {
            throw new Error(
              `${label} reads every iteration of "${producer}" with all() from inside loop ` +
                `"${loop}", where a task reads one iteration's value; pass the reference itself`,
            );
          }
        } else if (loop !== undefined && loop !== ownLoop) {
          throw new Error(
            `${label} takes "${producer}", a task of loop "${loop}", from outside that loop, ` +
              "where only every iteration's value can be read; read it with all() on the " +
              `reference loop() returned for "${loop}"`,
          );
        }
      }
    }
    for (const [taskId, mapping] of this.#mappings) {
      const ownLoop = this.#findEnclosingLoop(taskId);
      for (const source of [...Object.values(mapping.expand ?? {}), mapping.expandKwargs]) {
        const node = getSourceNode(source);
        if (node === undefined) continue;
        for (const { taskId: producer } of getSourceRefs(node)) {
          const loop = this.#findEnclosingLoop(producer);
          if (loop === undefined || loop === ownLoop) continue;
          throw new Error(
            `Task "${taskId}" of Dag "${this.dagId}" cannot expand over "${producer}", a task of ` +
              `loop "${loop}", from outside that loop; only a task of the same loop can expand ` +
              "over its output",
          );
        }
      }
    }
  }

  #createTaskRef(taskId: string): TaskRef {
    const task: TaskRef = {
      dagId: this.dagId,
      taskId,
      before: (...downstream) => {
        for (const other of downstream) this.#addOrderEdge(task, other, "before");
        return task;
      },
      after: (...upstream) => {
        for (const other of upstream) this.#addOrderEdge(other, task, "after");
        return task;
      },
    } as TaskRef;
    addSourceMethods(task, { kind: "ref", dagId: this.dagId, taskId, owner: task });
    brand(task, "TaskRef");
    return Object.freeze(task);
  }

  /** The reference that reads every iteration of `task`, a task of loop `loopId`: one per task. */
  #readAllIterations(loopId: string, task: unknown): TaskRef {
    const label = `all() of loop "${loopId}" of Dag "${this.dagId}"`;
    if (!(isTaskRef(task) || isMappedTaskRef(task)) || allIterationReads.has(task)) {
      throw new Error(`${label} takes a task reference, not ${describeValue(task)}`);
    }
    if (task.dagId !== this.dagId || this.#findEnclosingLoop(task.taskId) !== loopId) {
      throw new Error(`${label} takes a task of the loop, and "${task.taskId}" is not one`);
    }
    const cached = this.#allIterationRefs.get(task);
    if (cached !== undefined) return cached;
    // Not a source: its value is a sequence, which the types keep from map, zip and concat.
    const every = {
      dagId: this.dagId,
      taskId: task.taskId,
      before: (...downstream: readonly Node[]) => {
        for (const other of downstream) this.#addOrderEdge(every, other, "before");
        return every;
      },
      after: (...upstream: readonly Node[]) => {
        for (const other of upstream) this.#addOrderEdge(other, every, "after");
        return every;
      },
    } as TaskRef;
    brand(every, "TaskRef");
    allIterationReads.set(every, task);
    this.#allIterationRefs.set(task, Object.freeze(every));
    return every;
  }

  #addOrderEdge(upstreamNode: Node, downstreamNode: Node, verb: "before" | "after"): void {
    // Calling before() or after() on a labelled node throws, so only the argument can be a
    // labelled node.
    const argument = verb === "before" ? downstreamNode : upstreamNode;
    const labelled = labelledNodes.get(argument);
    // Every edge is checked before the first one is recorded, so a label on several nodes draws
    // all of its edges or none of them.
    const edges = (labelled?.nodes ?? [argument]).map((node) =>
      verb === "before"
        ? this.#checkOrderEdge(upstreamNode, node, verb)
        : this.#checkOrderEdge(node, downstreamNode, verb),
    );
    for (const [upstreamId, downstreamId] of edges) {
      this.#recordOrderEdge(upstreamId, downstreamId, labelled?.text, verb);
    }
  }

  #checkOrderEdge(
    upstreamNode: Node,
    downstreamNode: Node,
    verb: "before" | "after",
  ): readonly [string, string] {
    // An edge on it would order the body task, which runs once per iteration, not the whole loop.
    rejectAllIterations(upstreamNode, "before() or after()");
    rejectAllIterations(downstreamNode, "before() or after()");
    const upstream = resolveNode(upstreamNode);
    const downstream = resolveNode(downstreamNode);
    if (this.#finalized) {
      throw new Error(
        `An edge was drawn on Dag "${this.dagId}" after the Dag was read; ` +
          "declare every edge while the module is loading",
      );
    }
    // The argument is the one that can be foreign: the receiver is a node this
    // Dag handed out, since it is what carries the method.
    const other = verb === "before" ? downstream : upstream;
    this.#validateOwnNode(other, `${verb}()`);
    const upstreamId = nodeId(upstream)!;
    const downstreamId = nodeId(downstream)!;
    if (upstreamId === downstreamId) {
      throw new Error(
        `${verb}() cannot draw an edge from node "${upstreamId}" of Dag "${this.dagId}" to ` +
          "itself; an edge orders two different nodes",
      );
    }
    return [upstreamId, downstreamId];
  }

  #recordOrderEdge(
    upstreamId: string,
    downstreamId: string,
    text: string | undefined,
    verb: "before" | "after",
  ): void {
    const key = `${upstreamId}${EDGE_KEY_SEPARATOR}${downstreamId}`;
    // Idempotent, so an edge drawn from both ends is one edge.
    const edgeLabel = text ?? this.#orderEdges.get(key)?.label;
    this.#orderEdges.set(
      key,
      Object.freeze({
        upstream: upstreamId,
        downstream: downstreamId,
        ...(edgeLabel === undefined ? {} : { label: edgeLabel }),
      }),
    );
    if (text !== undefined) {
      this.#labellings.push(
        Object.freeze({
          upstream: upstreamId,
          downstream: downstreamId,
          label: text,
          receiver: verb === "before" ? "upstream" : "downstream",
        }),
      );
    }
  }

  #rejectLabel(node: unknown, context: string, deciderId: string): void {
    if (isLabelledNode(node)) {
      throw new Error(
        `${context} of Dag "${this.dagId}" was given Label.of(...).on(...); label a branch edge ` +
          `by redrawing it from "${deciderId}" with before(Label.of("text").on(task))`,
      );
    }
  }

  #validateOwnNode(node: Node, context: string): void {
    const id = nodeId(node);
    if (id === undefined && isLabelledNode(node)) {
      throw new Error(
        `${context} on Dag "${this.dagId}" was given Label.of(...).on(...), which ` +
          DUPLICATE_COPY_HINT,
      );
    }
    if (id === undefined) {
      throw new Error(
        `${context} on Dag "${this.dagId}" takes tasks and task groups this Dag handed out, ` +
          "not arbitrary values",
      );
    }
    if (node.dagId !== this.dagId) {
      throw new Error(
        `${context} cannot reach Dag "${node.dagId}" node "${id}" from Dag ` +
          `"${this.dagId}"; an edge joins two nodes of one Dag`,
      );
    }
    // Identity, not the ID: two Dag objects can carry the same dagId, and a
    // second resolved copy of this package brands its own nodes. A group is
    // checked the same way — matching on the ID alone would silently retarget
    // the edge at this Dag's own group of that name.
    if (this.#getHandedOut(node, id) !== node) {
      throw new Error(
        `${context} was given a reference to "${id}" that this Dag did not hand out; ` +
          `it comes from another Dag object with the same ID, or ${DUPLICATE_COPY_HINT}`,
      );
    }
  }

  #getHandedOut(node: Node, id: string): Node | undefined {
    if (isTaskRef(node)) return this.#tasks.get(id)?.task;
    if (isMappedTaskRef(node)) return this.#mappedRefs.get(id);
    return this.#groupRefs.get(id);
  }

  #assertCallable(taskId: string): void {
    if (this.#finalized) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" was called after the Dag was read; ` +
          "call every task while the module is loading",
      );
    }
    if (this.#inputs.has(taskId)) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" was already called; a task holds one place ` +
          "in a Dag, so call it once and reuse the reference",
      );
    }
  }

  #wire(taskId: string, inputs: unknown): void {
    this.#assertCallable(taskId);
    this.#inputs.set(taskId, this.#checkInputs(taskId, this.#inputsByName(taskId, inputs)));
  }

  #inputsByName(taskId: string, inputs: unknown): Record<string, unknown> {
    if (inputs === undefined) return {};
    // A reference is a plain object too, so `load(extracted)` would otherwise
    // read as a map of argument names.
    if (!isPlainRecord(inputs) || isReferenceLike(inputs)) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" takes one object naming its inputs: ` +
          "myTask({ rows, region })",
      );
    }
    return inputs;
  }

  #checkInputs(taskId: string, inputs: Record<string, unknown>): RecordedInputs {
    // Every own key, not just the enumerable string ones: a symbol key would be
    // copied by the spread below and so has to be checked, not stepped over.
    for (const key of Reflect.ownKeys(inputs)) {
      if (typeof key === "symbol") {
        throw new Error(
          `Input "${String(key)}" of task "${taskId}" is keyed by a symbol; ` +
            "an argument name is a string",
        );
      }
      const value = inputs[key];
      if (isLabelledNode(value)) {
        throw new Error(
          `Input "${key}" of task "${taskId}" was given Label.of(...).on(...), which only goes ` +
            "into before() or after(); pass the reference itself",
        );
      }
      if (isSource(value)) {
        throw new Error(
          `Input "${key}" of task "${taskId}" receives a whole map(), zip() or concat() result; ` +
            "only an expand argument can use one",
        );
      }
      if (isMappedTaskRef(value)) {
        if (value.dagId !== this.dagId) {
          throw new Error(
            `Input "${key}" of task "${taskId}" comes from Dag "${value.dagId}", not "${this.dagId}"`,
          );
        }
        if (this.#mappedRefs.get(value.taskId) !== value) {
          throw new Error(
            `Input "${key}" of task "${taskId}" was not returned by this Dag's "${value.taskId}"; ` +
              `it comes from another Dag object with the same ID, or ${DUPLICATE_COPY_HINT}`,
          );
        }
        continue;
      }
      // Anything unbranded is a literal argument, including a look-alike
      // `{dagId, taskId}` object: only a real reference makes an edge.
      if (!isTaskRef(value)) {
        const nested = findNestedTaskRef(value, new WeakSet());
        if (nested) {
          throw new Error(
            `Input "${key}" of task "${taskId}" holds a reference to "${nested.taskId}" inside a ` +
              "literal value, which draws no edge; pass the reference as the input itself, or " +
              "give each upstream its own argument",
          );
        }
        continue;
      }
      if (value.dagId !== this.dagId) {
        throw new Error(
          `Input "${key}" of task "${taskId}" comes from Dag "${value.dagId}", not "${this.dagId}"`,
        );
      }
      const upstream = this.#tasks.get(value.taskId);
      if (!upstream) {
        throw new Error(
          `Input "${key}" of task "${taskId}" refers to unregistered task "${value.taskId}"`,
        );
      }
      // Identity, not just the ID pair: two Dag objects can carry the same
      // dagId, and a second resolved copy of this package brands its own
      // references, so matching IDs do not make a reference this Dag handed out.
      const read = allIterationReads.get(value) ?? value;
      if ((isMappedTaskRef(read) ? this.#mappedRefs.get(read.taskId) : upstream.task) !== read) {
        throw new Error(
          `Input "${key}" of task "${taskId}" was not returned by this Dag's "${value.taskId}"; ` +
            `it comes from another Dag object with the same ID, or ${DUPLICATE_COPY_HINT}`,
        );
      }
    }
    return Object.freeze({ ...inputs }) as RecordedInputs;
  }

  #finalize(): void {
    if (this.#finalized) return;
    this.#addLoopGates();
    for (const [taskId, branches] of this.#conditions) {
      if (branches.whenTrue === undefined) {
        throw new Error(
          `Condition "${taskId}" of Dag "${this.dagId}" names no branch, so it decides nothing; ` +
            "give it one with .then(task)",
        );
      }
    }
    for (const [taskId, cases] of this.#branches) {
      if (cases.length === 0) {
        throw new Error(
          `Branch "${taskId}" of Dag "${this.dagId}" has no cases, so it decides nothing; ` +
            "give it the tasks to choose between with .case(task)",
        );
      }
    }
    for (const taskId of this.#tasks.keys()) {
      if (!this.#inputs.has(taskId)) {
        if (this.#partialOnly.has(taskId)) {
          throw new Error(
            `partial() of task "${taskId}" of Dag "${this.dagId}" was never expanded, so the task ` +
              "is never called; follow it with expand(...) or expandKwargs(...)",
          );
        }
        throw new Error(
          `Task "${taskId}" of Dag "${this.dagId}" is never called, so it has no place in the ` +
            "Dag; call the factory dag.task(...) returned",
        );
      }
    }
    this.#checkLoops();
    // Last, so a Dag that failed the check reports that same failure again
    // rather than reporting itself as already read.
    this.#finalized = true;
  }
}

// What Airflow accepts as a task id, and so what a name taken from a handler
// has to look like.
const TASK_ID_CHARACTERS = /^[\p{L}\p{N}_.-]+$/u;

// Python's GROUP_KEY_REGEX and validate_group_key limit: a group ID has no dot,
// since the dot is what joins it to what it holds.
const GROUP_ID_CHARACTERS = /^[\p{L}\p{N}_-]+$/u;
const GROUP_ID_MAX_LENGTH = 200;
// The options of a group other than prefixGroupId, each a string the serializer writes as given.
const GROUP_TEXT_OPTIONS: ReadonlySet<string> = new Set([
  "groupDisplayName",
  "tooltip",
  "docMd",
  "uiColor",
  "uiFgColor",
]);

function formatPath(path: readonly string[]): string {
  return path.map((id) => `"${id}"`).join(" -> ");
}

/** The shortest path along `edges` from `start` back to `start`, or `undefined` when there is none. */
function findCycleThrough(
  edges: ReadonlyMap<string, ReadonlySet<string>>,
  start: string,
): string[] | undefined {
  const parent = new Map<string, string>();
  const queue = [start];
  for (let i = 0; i < queue.length; i += 1) {
    const task = queue[i]!;
    for (const next of edges.get(task) ?? []) {
      if (next === start) {
        const path = [task];
        while (path[0] !== start) path.unshift(parent.get(path[0]!)!);
        return [...path, start];
      }
      if (!parent.has(next)) {
        parent.set(next, task);
        queue.push(next);
      }
    }
  }
  return undefined;
}

/** A value as an error message names it: its type, or the literal when short. */
function describeValue(value: unknown): string {
  if (value === null) return "null";
  if (value === undefined) return "undefined";
  if (typeof value === "object") return Array.isArray(value) ? "an array" : "an object";
  return `the ${typeof value} ${typeof value === "string" ? JSON.stringify(value) : String(value)}`;
}

/**
 * A handler's own function name, or undefined when it has none.
 *
 * Where a defaulted task id comes from. `airflow-ts-pack` bundles with esbuild's
 * `keepNames`, so the name survives minification; a bundler that drops names
 * leaves the empty string, which is why the empty string is not an id.
 */
function readFunctionName(handler: unknown): string | undefined {
  if (typeof handler !== "function") return undefined;
  const { name } = handler as { name?: unknown };
  return typeof name === "string" && name.length > 0 ? name : undefined;
}

function validateDagSpec(dagId: string, spec: DagSpec): void {
  const value: unknown = spec;
  if (!isPlainRecord(value)) {
    throw new Error(`spec for Dag "${dagId}" must be an object`);
  }
  for (const key of Reflect.ownKeys(value)) {
    if (typeof key !== "string" || !DAG_SPEC_KEYS.has(key)) {
      throw new Error(`Unknown option "${String(key)}" in the spec for Dag "${dagId}"`);
    }
  }
  rejectBlankQueue(value["queue"], `Dag "${dagId}"`);
  checkParams(`Dag "${dagId}"`, value["params"]);
  checkRetryPolicy(`Dag "${dagId}"`, value["retryPolicy"], false);
  checkDagCallbacks(`Dag "${dagId}"`, value);
  checkDagFields(`Dag "${dagId}"`, value);
  rejectRequiredParamOnSchedule(dagId, value);
}

// Python's DAG rejects a schedule when a param has no default, because a scheduled run has no conf
// to supply one.
function rejectRequiredParamOnSchedule(dagId: string, spec: Record<string, unknown>): void {
  if (spec["schedule"] === undefined || spec["schedule"] === null) return;
  const params = (spec["params"] ?? {}) as Record<string, { required?: unknown }>;
  const required = Object.entries(params).find(([, param]) => param.required === true);
  if (required) {
    throw new Error(
      `Dag "${dagId}" is not allowed to define a schedule, as param "${required[0]}" has no ` +
        "default value; give it a value, or leave the schedule out for a Dag that is triggered",
    );
  }
}

function rejectBlankQueue(queue: unknown, owner: string): void {
  if (typeof queue === "string" && queue.trim() === "") {
    throw new Error(`queue in the spec for ${owner} must not be blank`);
  }
}

// The Dag schema types trigger_rule and weight_rule as plain strings, so these mirror
// airflow/task/trigger_rule.py and weight_rule.py; dag.test.ts checks they still match.
const TRIGGER_RULE_VALUES = [
  "all_success",
  "all_failed",
  "all_done",
  "all_done_min_one_success",
  "all_done_setup_success",
  "one_success",
  "one_failed",
  "one_done",
  "none_failed",
  "none_skipped",
  "always",
  "none_failed_min_one_success",
  "all_skipped",
] as const;
/** A rule the scheduler uses to decide when a task runs, as its upstream tasks finish. */
export type TriggerRule = (typeof TRIGGER_RULE_VALUES)[number];
export const TRIGGER_RULES: ReadonlySet<string> = new Set(TRIGGER_RULE_VALUES);
export const isTriggerRule = (value: unknown): value is TriggerRule =>
  typeof value === "string" && TRIGGER_RULES.has(value);
const WEIGHT_RULE_VALUES = ["downstream", "upstream", "absolute"] as const;
/** How the scheduler computes a task's effective priority weight. */
export type WeightRule = (typeof WEIGHT_RULE_VALUES)[number];
export const WEIGHT_RULES: ReadonlySet<string> = new Set(WEIGHT_RULE_VALUES);
export const isWeightRule = (value: unknown): value is WeightRule =>
  typeof value === "string" && WEIGHT_RULES.has(value);

// Airflow accepts an unknown rule when the Dag is saved: a trigger rule then leaves the task
// never running and a weight rule fails every run of the Dag. A value that is not a string is
// left to the serializer, which rejects it.
function rejectUnknownRules(spec: Record<string, unknown>, owner: string): void {
  const triggerRule = spec["triggerRule"];
  if (typeof triggerRule === "string" && !TRIGGER_RULES.has(triggerRule)) {
    throw new Error(
      `triggerRule in the spec for ${owner} is ${JSON.stringify(triggerRule)}; ` +
        `use one of ${[...TRIGGER_RULES].join(", ")}`,
    );
  }
  const weightRule = spec["weightRule"];
  // Python also accepts a plugin's PriorityWeightStrategy import path; like the Go SDK, this does not.
  if (typeof weightRule === "string" && !WEIGHT_RULES.has(weightRule)) {
    throw new Error(
      `weightRule in the spec for ${owner} is ${JSON.stringify(weightRule)}; ` +
        `use one of ${[...WEIGHT_RULES].join(", ")}`,
    );
  }
}

/**
 * Internal: the task records of a Dag, for bundle lookups.
 *
 * Not re-exported from the package root, and the package `"exports"` map
 * blocks deep imports, so this is unreachable from outside the SDK.
 */
export function getDagTaskRecords(dag: Dag): ReadonlyMap<string, TaskRecord> {
  return taskRecordsOf(dag);
}

/**
 * Internal: the retry policy of a task: its own, or else the Dag's, never both. `undefined` for a
 * task with none, one that opted out with `RetryPolicy.none()`, and one a Python worker runs.
 */
export function getEffectiveRetryPolicy(dag: Dag, taskId: string): RetryPolicy | undefined {
  const record = taskRecordsOf(dag).get(taskId);
  if (record === undefined || record.operator?.runsInPython === true) return undefined;
  const own = record.spec.retryPolicy;
  const policy = own === undefined ? dag.spec.retryPolicy : own;
  return policy !== undefined && retryPolicyKind(policy) !== "none"
    ? (policy as RetryPolicy)
    : undefined;
}

/** Internal: every loop of a Dag, keyed by the full ID of its group. */
export function getDagLoops(dag: Dag): ReadonlyMap<string, LoopRecord> {
  return loopsOf(dag);
}

/**
 * Internal: the body task whose every iteration a reference returned by a loop's `all()` reads, or
 * `undefined` for any other reference.
 */
export function getAllIterationsRead(ref: TaskRef): TaskRef | MappedTaskRef | undefined {
  return allIterationReads.get(ref);
}

/** Internal: how each mapped task of a Dag was called, keyed by task ID. */
export function getDagTaskMappings(dag: Dag): ReadonlyMap<string, MappingRecord> {
  return mappingsOf(dag);
}

/** Internal: every task group of a Dag, keyed by full group ID. */
export function getDagTaskGroups(dag: Dag): ReadonlyMap<string, TaskGroupRecord> {
  return groupsOf(dag);
}

/** Internal: the order-only edges of a Dag, in the order they were drawn. */
export function getDagOrderEdges(dag: Dag): readonly OrderEdge[] {
  return orderEdgesOf(dag);
}

/** Internal: every label set on an order-only edge of a Dag, in the order it was set. */
export function getDagEdgeLabellings(dag: Dag): readonly EdgeLabelling[] {
  return labellingsOf(dag);
}

/** Internal: what each task of a Dag was called with, keyed by task ID.
 *  A task that has not been called is absent. */
export function getDagTaskInputs(dag: Dag): ReadonlyMap<string, RecordedInputs> {
  return inputsOf(dag);
}

/** Internal: the source file the Dag was constructed from, captured from
 *  `airflow-ts-pack`'s module-source tag. `undefined` when the constructor
 *  ran outside a packed bundle (e.g. a unit test that instantiates `Dag`
 *  directly), which the manifest omits rather than records as an empty path. */
export function getDagDefinedIn(dag: Dag): string | undefined {
  return definedInOf(dag);
}

/**
 * Internal: check that `dag` is fully laid out, then finalize it against further wiring.
 *
 * Idempotent, and never part of the public surface: a Dag is finished when its
 * module has finished loading, so there is nothing for an author to call.
 */
export function finalizeDag(dag: Dag): void {
  finalizeOf(dag);
}
