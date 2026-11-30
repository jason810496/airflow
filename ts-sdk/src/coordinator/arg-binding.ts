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

// The call arguments Airflow captured for a task, delivered by name.
//
// A Python Dag declares a task that runs in another language with `@task.stub`
// and calls it TaskFlow-style, as in `transform("uk", extract())`. Airflow
// materializes that call site into an ordered, named spec and delivers it as
// `StartupDetails.ti_context.arg_bindings`; this turns it back into the object
// the handler destructures, pulling any upstream output the call passed.
//
// A task of a TypeScript Dag is called the same way, and a mapped one is called once per
// instance (ADR-0016): the supervisor's Python sidecar picks the instance's elements, and this
// applies what is left to the runtime, the `map()` callables and the `expandKwargs` keys.
//
// Names bind by folding on both sides, so nothing has to be declared for a
// Python `region_code` to reach a handler's `regionCode`.

import { XCOM_RETURN_KEY, type CoordinatorClient } from "./client.js";
import type { LogChannel } from "./log-channel.js";
import { makeXComSequence } from "./xcom-sequence.js";
import type {
  ArgBindings,
  ArgBindingsResult,
  ArgValueSchema,
  ResolvedLiteralArgBinding,
  TaskArgBinding,
  XComArgBinding,
  XComSequenceArgBinding,
} from "../generated/supervisor.js";
import type { JsonValue } from "../sdk/client-types.js";
import { SkipError } from "../sdk/skip.js";

/** What Airflow stamps on an argument the Dag declared as a Python `int`. */
const INT64_FORMAT = "int64";

/** The name of a `spread` binding, whose element fills several arguments. */
const SPREAD_NAME = "**";

const PROTOCOL_PROBES = new Set(["then", "toJSON"]);

/**
 * Fold a name to the token both sides are matched on.
 *
 * Identical to the Go SDK's `strings.ToLower(strings.ReplaceAll(name, "_", ""))`,
 * so one Python signature binds the same way in either SDK. Only `_` is
 * removed, because it is the only separator a Python parameter name can
 * contain.
 */
export function foldArgName(name: string): string {
  return name.replaceAll("_", "").toLowerCase();
}

/** A task's call arguments, ready to hand to its handler. */
export interface BoundArgs {
  /**
   * The object the handler is called with, a Proxy over the wire names: reading
   * a name folds it on demand, so `regionCode` and `region_code` both reach
   * Python's `region_code`.
   */
  readonly args: object;
  /**
   * Python's names, in the calling signature's declaration order. What
   * `Object.keys(args)` yields, and what a failing task reports.
   */
  readonly names: readonly string[];
}

const EMPTY_ARGS: BoundArgs = { args: Object.freeze({}), names: Object.freeze([]) };

/** What running a binding's `map()` callables gave: the argument, or a skip of the instance. */
export interface MapOutcome {
  readonly skipped: boolean;
  readonly value: JsonValue;
}

/** What {@link resolveArgs} needs beyond the spec itself. */
export interface ArgBindingDeps {
  readonly client: CoordinatorClient;
  /** The task's abort signal, so a terminated task stops mid-pull. */
  readonly signal: AbortSignal;
  readonly logs: LogChannel;
  /** Renames the handler declared with `withArgNames`, which beat folding. */
  readonly argNames: ReadonlyMap<string, string>;
  /**
   * Run argument `name`'s `map()` callables on `value`, the Dag definition's own. `undefined` for a
   * stub TaskHandler, whose Python callables the supervisor's sidecar already ran.
   */
  readonly applyMap?: (name: string, value: JsonValue) => Promise<MapOutcome>;
}

/** What `ti_context.arg_bindings` or the sidecar's `ArgBindingsResult` holds. */
export type InputBindings = ArgBindings | ArgBindingsResult["bindings"] | undefined;

type InputBinding = TaskArgBinding | ResolvedLiteralArgBinding;

/** The bindings this SDK binds: the sidecar resolves every `param` and `kwargs` before they get here. */
type BindableBinding = XComArgBinding | ResolvedLiteralArgBinding | XComSequenceArgBinding;

/** Thrown for a binding this SDK cannot bind, which no retry can change. */
export class UnsupportedBindingError extends Error {
  constructor(name: string | undefined, what: string) {
    super(`${name === undefined ? "Task arguments" : `Task argument "${name}"`}: ${what}`);
    this.name = "UnsupportedBindingError";
  }
}

// The fields of each kind this SDK knows how to act on; a field beyond them is a newer Airflow's.
const KNOWN_KEYS: Readonly<Record<"xcom" | "sequence" | "literal", ReadonlySet<string>>> = {
  xcom: new Set(["kind", "name", "task_id", "value_schema"]),
  sequence: new Set(["kind", "name", "task_id", "value_schema"]),
  literal: new Set([
    "kind",
    "name",
    "value",
    "value_schema",
    "from_default",
    "apply_map",
    "kwarg",
    "fallback",
    "spread",
  ]),
};

/**
 * Fail without retry on a binding this SDK cannot bind: a kind or a field it does not know, or a
 * `param` or `kwargs` entry the sidecar should have resolved.
 *
 * An operator task runs this before it starts, whether or not it reads its arguments.
 */
export function checkArgBindings(
  bindings: InputBindings,
  deps?: Pick<ArgBindingDeps, "applyMap">,
): void {
  for (const binding of bindings ?? []) checkBindable(binding, deps);
}

/**
 * Resolve `ti_context.arg_bindings`, or the sidecar's resolved bindings, into the object a task
 * handler receives.
 *
 * A binding this SDK cannot honour fails the task before the handler can write anything.
 *
 * @throws SkipError when a `map()` callable skips this instance.
 */
export async function resolveArgs(
  bindings: InputBindings,
  deps: ArgBindingDeps,
): Promise<BoundArgs> {
  // Absent for an Airflow too old to send a spec, and for a task called with no
  // arguments. Both mean the handler's parameter has nothing in it.
  if (bindings == null || bindings.length === 0) return EMPTY_ARGS;

  // Checked in full before anything is pulled, leaving no half-resolved call behind.
  // The refusals no retry can fix come first, so they win over an error a retry might fix.
  checkArgBindings(bindings, deps);
  const bindable = bindings as readonly BindableBinding[];
  for (const binding of bindable) {
    if (binding.kind === "literal" && !hasMapSteps(binding)) {
      checkExactInteger(binding.name, literalValue(binding.value), binding.value_schema);
    }
  }

  const byFold = new Map<string, string>();
  let pullsUpstream = false;
  for (const binding of bindable) {
    if (!isSpread(binding)) addName(byFold, binding.name);
    pullsUpstream ||= binding.kind === "xcom";
  }

  // Every upstream pull in flight at once, so a task called with four of them
  // waits for one round-trip rather than four.
  const resolveAll = (): Promise<unknown[]> =>
    Promise.all(
      bindable.map(async (binding): Promise<unknown> => {
        switch (binding.kind) {
          case "xcom":
            return pullXComArg(binding, deps.client);
          case "sequence":
            return makeXComSequence(deps.client, binding.task_id);
          case "literal":
            return literalValue(binding.value);
        }
      }),
    );
  // Literals need no request, so only a call that pulls races the abort signal.
  const resolved = pullsUpstream ? await abortable(resolveAll, deps.signal) : await resolveAll();

  const { names, values } = await applyMapSteps(bindable, resolved, byFold, deps);
  return { args: makeArgsProxy(names, byFold, values, deps), names };
}

/**
 * ADR-0016's runtime step 4, per binding: the `map()` callables, then `kwarg` and its `fallback`,
 * then `spread`.
 */
async function applyMapSteps(
  bindable: readonly BindableBinding[],
  resolved: readonly unknown[],
  byFold: Map<string, string>,
  deps: ArgBindingDeps,
): Promise<{ names: string[]; values: Map<string, unknown> }> {
  // An `expandKwargs()` element is shared by every argument that takes a key of it, and by a
  // spread, so its callables run once and its keys are checked together.
  const applied = new Map<string, Promise<MapOutcome>>();
  const elements: unknown[] = [];
  const kwargNames = new Map<string, Set<string>>();
  for (const [index, binding] of bindable.entries()) {
    let element = resolved[index];
    if (binding.kind === "literal") {
      if (binding.apply_map) {
        element = await applyMapOnce(binding, element as JsonValue, applied, deps);
      }
      if (binding.kwarg != null) {
        const key = getSharedKey(binding, resolved[index]);
        kwargNames.set(key, (kwargNames.get(key) ?? new Set<string>()).add(binding.kwarg));
      }
    }
    elements.push(element);
  }
  for (const [index, binding] of bindable.entries()) {
    if (binding.kind !== "literal" || binding.kwarg == null) continue;
    checkKwargKeys(elements[index], kwargNames.get(getSharedKey(binding, resolved[index]))!);
  }

  const names: string[] = [];
  const values = new Map<string, unknown>();
  const fixed = new Set(bindable.filter((binding) => !isSpread(binding)).map(({ name }) => name));
  for (const [index, binding] of bindable.entries()) {
    let value = elements[index];
    if (binding.kind === "literal") {
      if (binding.kwarg != null) value = takeKwarg(binding, value);
      if (binding.spread) {
        if (!isRecord(value)) {
          throw new Error(
            `This instance's expandKwargs() element is ${describe(value)}, not an object of arguments`,
          );
        }
        for (const [key, item] of Object.entries(value)) {
          if (fixed.has(key)) {
            throw new Error(
              `This instance's expandKwargs() element sets "${key}", which partial() already sets; ` +
                "give each argument once",
            );
          }
          addName(byFold, key);
          names.push(key);
          values.set(key, item);
        }
        continue;
      }
    }
    names.push(binding.name);
    values.set(binding.name, value);
  }
  return { names, values };
}

function addName(byFold: Map<string, string>, name: string): void {
  const fold = foldArgName(name);
  const clash = byFold.get(fold);
  if (clash !== undefined) {
    throw new Error(
      `Task arguments "${clash}" and "${name}" both fold to "${fold}", so a handler cannot ` +
        "name them apart; rename one in the @task.stub signature",
    );
  }
  byFold.set(fold, name);
}

function isSpread(binding: BindableBinding): boolean {
  return binding.kind === "literal" && binding.spread === true;
}

function hasMapSteps(binding: ResolvedLiteralArgBinding): boolean {
  return Boolean(binding.apply_map) || binding.kwarg != null || binding.spread === true;
}

/**
 * What one `expandKwargs()` element is called by, so that every argument reading it shares one
 * run of its callables. An argument of `expand()` has its own.
 */
function getSharedKey(binding: ResolvedLiteralArgBinding, value: unknown): string {
  const shared = binding.kwarg != null || binding.spread === true;
  return `${shared ? SPREAD_NAME : binding.name}\u0000${JSON.stringify(value)}`;
}

/**
 * Run a binding's `map()` callables once per instance, even when several arguments share them, as
 * an `expandKwargs()` element's do.
 */
async function applyMapOnce(
  binding: ResolvedLiteralArgBinding,
  value: JsonValue,
  applied: Map<string, Promise<MapOutcome>>,
  deps: ArgBindingDeps,
): Promise<JsonValue> {
  const key = getSharedKey(binding, value);
  let outcome = applied.get(key);
  if (outcome === undefined) {
    outcome = deps.applyMap!(binding.name, value);
    applied.set(key, outcome);
  }
  const { skipped, value: mapped } = await outcome;
  if (skipped)
    throw new SkipError(`A map() callable of argument "${binding.name}" skipped this instance`);
  return mapped;
}

/** Fail an element with a key that no argument takes: the sidecar cannot see keys a `map()` built. */
function checkKwargKeys(element: unknown, taken: ReadonlySet<string>): void {
  if (!isRecord(element)) return;
  const stray = Object.keys(element).find((key) => !taken.has(key));
  if (stray !== undefined) {
    throw new Error(
      `This instance's expandKwargs() element has the key "${stray}", which is not an argument of ` +
        `this task, or which partial() already sets; its arguments are: ${[...taken].join(", ")}`,
    );
  }
}

function takeKwarg(binding: ResolvedLiteralArgBinding, value: unknown): unknown {
  const kwarg = binding.kwarg!;
  if (isRecord(value) && Object.hasOwn(value, kwarg)) return value[kwarg];
  // A `fallback` of null is a fallback, so it is its presence that counts and not its value.
  if (Object.hasOwn(binding, "fallback")) return literalValue(binding.fallback);
  throw new Error(
    `Task argument "${binding.name}" has no value: this instance's expandKwargs() element has no ` +
      `key "${kwarg}", and neither partial() nor the signature gives one`,
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function describe(value: unknown): string {
  return value === null ? "null" : Array.isArray(value) ? "an array" : `a ${typeof value}`;
}

/** Airflow omits `value` for a literal whose value is null. */
function literalValue(value: unknown): JsonValue {
  return (value ?? null) as JsonValue;
}

/**
 * Refuse a binding this SDK cannot honour, whatever the retries: one of a kind or with a field it does
 * not know, or one the sidecar should have resolved.
 */
function checkBindable(
  binding: InputBinding,
  deps: Pick<ArgBindingDeps, "applyMap"> | undefined,
): void {
  // A newer Airflow can add a kind the generated union does not have, so it is read back off the value.
  const kind: unknown = (binding as { kind?: unknown }).kind;
  const name = "name" in binding ? binding.name : undefined;
  if (kind === "xcom" || kind === "sequence" || kind === "literal") {
    checkBoundKeys(binding, name, KNOWN_KEYS[kind]);
    if (kind === "literal" && (binding as ResolvedLiteralArgBinding).apply_map) {
      if (deps?.applyMap === undefined) {
        throw new UnsupportedBindingError(
          name,
          "it has map() callables, but this task has none to run",
        );
      }
    }
    return;
  }
  if (kind === "param" || kind === "kwargs") {
    throw new UnsupportedBindingError(
      name,
      `binding kind "${kind}", which the supervisor's Python sidecar resolves before the task ` +
        "binds it; this Airflow did not",
    );
  }
  throw new UnsupportedBindingError(
    name,
    `binding kind ${JSON.stringify(kind)}, which this version of @apache-airflow/ts-sdk cannot ` +
      "bind; upgrade it to match this Airflow release",
  );
}

// Null and false are the schema defaults of the other fields and carry nothing, so they are skipped.
function checkBoundKeys(
  binding: InputBinding,
  name: string | undefined,
  bound: ReadonlySet<string>,
): void {
  for (const [key, value] of Object.entries(binding).sort(([a], [b]) => (a < b ? -1 : 1))) {
    if (bound.has(key) || value == null || value === false) continue;
    throw new UnsupportedBindingError(
      name,
      `field "${key}", which this version of @apache-airflow/ts-sdk cannot act on; upgrade it to ` +
        "match this Airflow release",
    );
  }
}

/** Pull the upstream task's output this argument was called with. */
async function pullXComArg(binding: XComArgBinding, client: CoordinatorClient): Promise<JsonValue> {
  const entry = await client.getXComEntry({ key: XCOM_RETURN_KEY, taskId: binding.task_id });
  if (!entry.found) {
    throw new Error(
      `Task argument "${binding.name}" takes the output of upstream task "${binding.task_id}", ` +
        `which pushed no ${XCOM_RETURN_KEY} XCom; a task that returns nothing pushes none`,
    );
  }
  checkExactInteger(binding.name, entry.value, binding.value_schema);
  return entry.value;
}

/**
 * Refuse an integer JavaScript already failed to hold.
 *
 * A Python `int` outranges what a `number` represents exactly, so binding one
 * silently hands the handler a different value from the one the Dag produced.
 */
function checkExactInteger(
  name: string,
  value: JsonValue,
  schema: ArgValueSchema | null | undefined,
): void {
  if (schema?.["format"] !== INT64_FORMAT) return;
  if (typeof value !== "number" || Math.abs(value) <= Number.MAX_SAFE_INTEGER) return;
  throw new Error(
    `Task argument "${name}" is a 64-bit integer of ${value}, beyond the ` +
      `±${Number.MAX_SAFE_INTEGER} a JavaScript number holds exactly, so its low digits ` +
      "are already lost; carry it across the language boundary as a string instead",
  );
}

/**
 * Run `work`, giving up as soon as `signal` aborts.
 *
 * The comm channel cannot cancel a request in flight, so this abandons the reply, not the pull.
 * Nothing else listens for termination while arguments resolve, so a mid-pull kill would stall.
 * `work` is a thunk so an already-aborted task issues no request at all.
 */
export async function abortable<T>(work: () => Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) throw abortError(signal);
  let onAbort!: () => void;
  const aborted = new Promise<never>((_resolve, reject) => {
    onAbort = () => reject(abortError(signal));
  });
  signal.addEventListener("abort", onAbort, { once: true });
  try {
    return await Promise.race([work(), aborted]);
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
}

function abortError(signal: AbortSignal): Error {
  const reason: unknown = signal.reason;
  return new Error(
    "Aborted while resolving this task's arguments from its upstream tasks: " +
      (reason instanceof Error ? reason.message : String(reason)),
  );
}

/**
 * The object a handler destructures.
 *
 * A Proxy rather than a pre-built object with both spellings, because the SDK
 * has no way to know which spelling a handler will use: it sees Python's names
 * and nothing else. Folding on read means binding needs nothing declared on
 * either side, and no guess about the TypeScript name is ever materialized.
 * It is also what lets a `withArgNames` entry take precedence, decided per read.
 */
function makeArgsProxy(
  names: readonly string[],
  byFold: ReadonlyMap<string, string>,
  values: ReadonlyMap<string, unknown>,
  deps: ArgBindingDeps,
): object {
  const { argNames, logs } = deps;
  const resolve = (property: string): string | undefined => {
    // An explicit rename wins and never falls back to folding, so a wrong entry misses.
    const renamed = argNames.get(property);
    if (renamed !== undefined) return values.has(renamed) ? renamed : undefined;
    return values.has(property) ? property : byFold.get(foldArgName(property));
  };

  // A null prototype so a read never reaches Object.prototype: a Python
  // argument named `constructor` or `toString` must bind like any other, and a
  // handler destructuring one that was not passed must miss rather than get a
  // function.
  return new Proxy(Object.create(null) as Record<string, unknown>, {
    get(_target, property) {
      // Only string keys are arguments. A symbol read is something else, such
      // as `Symbol.toPrimitive` during string coercion, and is not a miss.
      if (typeof property !== "string") return undefined;
      const name = resolve(property);
      if (name !== undefined) return values.get(name);
      if (PROTOCOL_PROBES.has(property)) return undefined;
      // Logged, never thrown: a destructuring default such as
      // `{ runId = "manual" }` is a legitimate miss, and nothing here can tell
      // one from a typo.
      logs.warning("Task argument not bound by this task's call", {
        requested: property,
        // Tells a wrong `withArgNames` entry apart from an argument the call never passed.
        renamed_to: argNames.get(property) ?? null,
        bound: [...names],
      });
      return undefined;
    },
    has(_target, property) {
      // `in` folds like a read, so `"regionCode" in args` answers for the
      // Python `region_code` the handler would actually receive.
      return typeof property === "string" && resolve(property) !== undefined;
    },
    ownKeys() {
      // Python's names: the SDK has no TypeScript-side names to enumerate, so
      // `Object.keys` and rest destructuring (`{ ...rest }`) report what the
      // wire actually delivered.
      return [...names];
    },
    getOwnPropertyDescriptor(_target, property) {
      if (typeof property !== "string" || !values.has(property)) return undefined;
      // Enumerable and configurable, or `ownKeys` would throw an invariant
      // error for a key the target itself does not have.
      return {
        value: values.get(property),
        writable: false,
        enumerable: true,
        configurable: true,
      };
    },
    set(_target, property) {
      throw new Error(
        `Cannot assign to task argument ${String(property)}: bound arguments are read-only`,
      );
    },
    deleteProperty(_target, property) {
      throw new Error(
        `Cannot delete task argument ${String(property)}: bound arguments are read-only`,
      );
    },
  });
}
