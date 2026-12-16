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

// Declares an operator under its Python class path, and builds the task a Dag adds from it. With a
// class, the runtime runs it through the operator lifecycle (`coordinator/lifecycle.ts`). Without
// one, Python implements the operator, and the task only carries the class path and the arguments.

import type { BaseOperator } from "./base-operator.js";
import type { JsonValue } from "./client-types.js";
import { findNestedTaskRef, isPlainRecord, isTaskRef, type TaskInputs } from "./dag.js";
import { isMappedTaskRef } from "./mapping.js";
import {
  brandOperator,
  type Operator,
  type OperatorKwarg,
  type OperatorLifecycle,
  type UnsupportedOptions,
} from "./operator.js";
import { toPlainJson } from "./plain-json.js";

// The arguments of an operator as one object, which is empty for an operator that takes none.
type ArgsOf<TArgs extends object | void> = [TArgs] extends [void] ? Record<never, never> : TArgs;

/** How a Python value that JSON has no type for is written: a `datetime`, or a `timedelta` in seconds. */
type ParamFormat = "date-time" | "duration-seconds";

interface DeclaredParam {
  readonly name: string;
  readonly required?: boolean;
  readonly format?: ParamFormat;
}

/** What names an operator the way its Python counterpart is named. */
export interface ProviderOperatorMeta<TArgs extends object | void> {
  /** The Python module of the operator's class path. */
  readonly module: string;
  /** The Python class name of the operator's class path. */
  readonly className: string;
  /**
   * The Python argument name of each TypeScript argument. Set `format` to `"date-time"` for an
   * argument that takes a `Date`, or to `"duration-seconds"` for one that takes a number of seconds
   * for a Python `timedelta`.
   */
  readonly params: {
    readonly [K in keyof ArgsOf<TArgs>]-?: {
      readonly name: string;
      readonly required?: boolean;
      readonly format?: ParamFormat;
    };
  };
  /**
   * Python names of the arguments that are template fields. The Dag lists them as `template_fields`,
   * and Python renders a value the call passed for one before the operator runs.
   */
  readonly templateFields?: readonly string[];
  /** Whether the operator is a sensor, so Airflow holds a task that reschedules until its next poke. */
  readonly isSensor?: boolean;
  /** Whether the operator skips its downstream tasks, as Python's `SkipMixin` does. */
  readonly canSkipDownstream?: boolean;
  /** The color of the task in the UI, as Python's `ui_color`. */
  readonly uiColor?: string;
  /** The label color of the task in the UI, as Python's `ui_fgcolor`. */
  readonly uiFgcolor?: string;
}

/** A task an operator backs, which `dag.task(taskId, operatorTask, options)` adds to a Dag. */
export type OperatorTask<TResult = unknown> = Operator<void, TResult>;

/** The arguments of a provider operator: `TaskInputs`, where a `Date` also stands for a date-time argument. */
type ProviderInputs<TArgs extends object | void> = {
  [K in keyof ArgsOf<TArgs>]:
    TaskInputs<ArgsOf<TArgs>>[K] | (Date extends ArgsOf<TArgs>[K] ? Date : never);
};

/**
 * What `defineProviderOperator` returns: call it with the task's arguments to get the task. An
 * argument is a value, or the result of an upstream task, which draws an edge as a task's input does.
 */
export type ProviderOperator<TArgs extends object | void, TResult = unknown> =
  object extends ProviderInputs<TArgs>
    ? (args?: ProviderInputs<TArgs>) => OperatorTask<TResult>
    : (args: ProviderInputs<TArgs>) => OperatorTask<TResult>;

// A Python worker builds the operator from its arguments, and applies no other setting of the task.
const PYTHON_PROVIDER_UNSUPPORTED_OPTIONS: UnsupportedOptions = {
  names: [
    "doXcomPush",
    "returnsDagResult",
    "retryPolicy",
    "onExecuteCallback",
    "onSuccessCallback",
    "onFailureCallback",
    "onRetryCallback",
    "onSkippedCallback",
  ],
  reason:
    "the Python worker builds the operator from its arguments and applies no other task setting",
};

/**
 * Declare an operator, and get the function that builds its tasks.
 *
 * With a class that extends `BaseOperator`, TypeScript implements the operator:
 *
 * ```ts
 * const ScaleOperator = defineProviderOperator<ScaleArgs, number>(
 *   {
 *     module: "my_company.operators",
 *     className: "ScaleOperator",
 *     params: { base: { name: "base", required: true }, factor: { name: "factor", required: true } },
 *   },
 *   Scale,
 * );
 *
 * dag.task("scale", ScaleOperator({ base: produce, factor: 7 }))();
 * ```
 *
 * Without a class, Python implements it, and a Python worker runs the task. Only the result of a
 * task can be passed as a whole argument, and only for a template field:
 *
 * ```ts
 * const S3CreateObjectOperator = defineProviderOperator<S3CreateObjectArgs>({
 *   module: "airflow.providers.amazon.aws.operators.s3",
 *   className: "S3CreateObjectOperator",
 *   params: { s3Key: { name: "s3_key", required: true }, data: { name: "data", required: true } },
 *   templateFields: ["s3_key", "data"],
 * });
 * ```
 *
 * The task takes its arguments here, not from the factory `dag.task` returns, which is called with
 * none. Its serialized `task_type` is `className`, and the arguments are bound to it by name.
 */
export function defineProviderOperator<TArgs extends object | void, TResult = unknown>(
  meta: ProviderOperatorMeta<TArgs>,
  operator?: new () => BaseOperator<TArgs, TResult>,
): ProviderOperator<TArgs, TResult> {
  const declared = readMeta(meta);
  if (operator !== undefined && typeof operator !== "function") {
    throw new Error(
      `defineProviderOperator(...) for "${declared.className}" needs the operator class as its second ` +
        "argument, or none to bind an operator that Python implements",
    );
  }
  const { className, module, params, templateFields } = declared;
  const lifecycle: OperatorLifecycle | undefined = operator && {
    create: () => new operator(),
    params,
    templateFields,
  };
  const build = (args?: TaskInputs<ArgsOf<TArgs>>): OperatorTask<TResult> => {
    const call = readCall(declared, args, operator !== undefined);
    return brandOperator<OperatorTask<TResult>>({
      operatorName: className,
      taskType: className,
      requiresTaskId: true,
      label: className,
      taskIdExample: `dag.task("my_task", ${className}({ ... }))`,
      takesNoInputs: true,
      boundInputs: call.inputs,
      operatorKwargs: call.kwargs,
      ...(declared.canSkipDownstream && { canSkipDownstream: true }),
      ...(lifecycle
        ? { lifecycle }
        : { runsInPython: true, unsupportedOptions: PYTHON_PROVIDER_UNSUPPORTED_OPTIONS }),
      serialize: () => ({
        _task_module: module,
        template_fields: [...templateFields],
        ...(declared.isSensor && { _is_sensor: true }),
        ...(declared.uiColor !== undefined && { ui_color: declared.uiColor }),
        ...(declared.uiFgcolor !== undefined && { ui_fgcolor: declared.uiFgcolor }),
      }),
      // A runtime reaches `execute` for a task it cannot run: a class-backed one runs through the
      // lifecycle, and a Python-implemented one runs on a Python worker.
      execute: (op) =>
        Promise.resolve(
          op.fail(
            operator
              ? `${className} runs through the operator lifecycle, not execute()`
              : `${className} is implemented in Python, so a Python worker has to run it; ` +
                  "do not route its queue to a TypeScript coordinator",
          ),
        ),
    });
  };
  Object.defineProperty(build, PROVIDER_OPERATOR, {
    value: Object.freeze({ module, className, ...(lifecycle && { lifecycle }) }),
  });
  return build as ProviderOperator<TArgs, TResult>;
}

// Read back by the provider runner, which holds only the function a provider registered. A global
// symbol, so a provider that resolves its own copy of the SDK is read by the runner's copy.
const PROVIDER_OPERATOR = Symbol.for("airflow.ts-sdk.provider-operator");

/** What `defineProviderOperator` declared for an operator the runtime can run. */
export interface DeclaredProviderOperator {
  readonly module: string;
  readonly className: string;
  /** Absent when Python implements the operator. */
  readonly lifecycle?: OperatorLifecycle;
}

/** Internal: what `defineProviderOperator` declared for `operator`, or `undefined` for any other value. */
export function getProviderOperator(operator: unknown): DeclaredProviderOperator | undefined {
  if (typeof operator !== "function") return undefined;
  return (operator as unknown as Record<symbol, DeclaredProviderOperator | undefined>)[
    PROVIDER_OPERATOR
  ];
}

interface DeclaredOperator {
  readonly module: string;
  readonly className: string;
  readonly params: Readonly<Record<string, DeclaredParam>>;
  readonly templateFields: readonly string[];
  readonly isSensor: boolean;
  readonly canSkipDownstream: boolean;
  readonly uiColor?: string;
  readonly uiFgcolor?: string;
}

const PARAM_FORMATS: readonly unknown[] = ["date-time", "duration-seconds"];

function readMeta(meta: unknown): DeclaredOperator {
  if (!isPlainRecord(meta)) {
    throw new Error("defineProviderOperator(...) takes the operator's meta object");
  }
  const { module, className, params, templateFields = [] } = meta;
  if (typeof module !== "string" || module.length === 0) {
    throw new Error("defineProviderOperator(...) meta needs the Python module of the operator");
  }
  if (typeof className !== "string" || className.length === 0) {
    throw new Error(`defineProviderOperator(...) meta of "${module}" needs the Python className`);
  }
  const label = `defineProviderOperator(...) meta of "${className}"`;
  if (!isPlainRecord(params)) throw new Error(`${label} needs params, an object keyed by argument`);
  const pythonNames = new Set<string>();
  const declaredParams: Record<string, DeclaredParam> = {};
  for (const [argument, param] of Object.entries(params)) {
    const name = isPlainRecord(param) ? param["name"] : undefined;
    if (typeof name !== "string" || name.length === 0) {
      throw new Error(`${label} needs the Python name of argument "${argument}"`);
    }
    if (pythonNames.has(name)) {
      throw new Error(`${label} gives two arguments the Python name "${name}"`);
    }
    pythonNames.add(name);
    const { required, format } = param as Record<string, unknown>;
    if (format !== undefined && !PARAM_FORMATS.includes(format)) {
      throw new Error(
        `${label} gives argument "${argument}" the format ${JSON.stringify(format)}; ` +
          'it is "date-time" or "duration-seconds"',
      );
    }
    declaredParams[argument] = Object.freeze({
      name,
      ...(required === true && { required: true }),
      ...(format !== undefined && { format: format as ParamFormat }),
    });
  }
  if (
    !Array.isArray(templateFields) ||
    templateFields.some((field) => typeof field !== "string" || !pythonNames.has(field))
  ) {
    throw new Error(
      `${label} lists templateFields that are not the Python name of an argument; ` +
        `the names are ${[...pythonNames].join(", ") || "(none)"}`,
    );
  }
  for (const flag of ["isSensor", "canSkipDownstream"] as const) {
    if (meta[flag] !== undefined && typeof meta[flag] !== "boolean") {
      throw new Error(`${label} needs ${flag} to be a boolean`);
    }
  }
  for (const color of ["uiColor", "uiFgcolor"] as const) {
    if (meta[color] !== undefined && typeof meta[color] !== "string") {
      throw new Error(`${label} needs ${color} to be a string`);
    }
  }
  return {
    module,
    className,
    params: Object.freeze(declaredParams),
    templateFields: [...(templateFields as string[])],
    isSensor: meta["isSensor"] === true,
    canSkipDownstream: meta["canSkipDownstream"] === true,
    ...(typeof meta["uiColor"] === "string" && { uiColor: meta["uiColor"] }),
    ...(typeof meta["uiFgcolor"] === "string" && { uiFgcolor: meta["uiFgcolor"] }),
  };
}

interface ReadCall {
  /** What the Dag wires, by TypeScript name: an upstream result or a JSON value. */
  readonly inputs: Record<string, OperatorKwarg["value"]>;
  /** The same arguments by Python name, in the order `params` declares them. */
  readonly kwargs: readonly OperatorKwarg[];
}

/**
 * The arguments a task is called with, checked and copied. An omitted optional argument is left
 * out. A `Date` is written as its ISO string, and the runtime that runs the operator reads it back by
 * the argument's `format`.
 */
function readCall(declared: DeclaredOperator, args: unknown, hasClass: boolean): ReadCall {
  const { className, params, templateFields } = declared;
  if (args === undefined) args = {};
  // A reference is a plain object too, so `Scale(produce)` would otherwise read as a map of arguments.
  if (!isPlainRecord(args) || isTaskRef(args)) {
    throw new Error(`${className}(...) takes one object naming its arguments`);
  }
  for (const argument of Object.keys(args)) {
    if (!Object.hasOwn(params, argument)) {
      throw new Error(
        `Unknown argument "${argument}" for ${className}(...); it takes ${Object.keys(params).join(", ") || "none"}`,
      );
    }
  }
  const inputs: Record<string, OperatorKwarg["value"]> = {};
  const kwargs: OperatorKwarg[] = [];
  for (const [argument, param] of Object.entries(params)) {
    const value = args[argument];
    if (value === undefined) {
      if (param.required === true) {
        throw new Error(`${className}(...) needs the argument "${argument}"`);
      }
      continue;
    }
    const where = `${className}(...) argument "${argument}"`;
    let kwarg: Pick<OperatorKwarg, "value" | "valueSchema">;
    if (isMappedTaskRef(value)) {
      if (!hasClass) {
        throw new Error(`${where} was given the result of a mapped task, which Python cannot take`);
      }
      kwarg = { value };
    } else if (isTaskRef(value)) {
      if (!hasClass && !templateFields.includes(param.name)) {
        throw new Error(
          `${where} was given the result of task "${value.taskId}", but "${param.name}" is not a ` +
            "template field, so Python cannot take a task result for it",
        );
      }
      kwarg = { value };
    } else if (findNestedTaskRef(value, new WeakSet())) {
      // `dag.task` rejects it where it wires the inputs, and names the task.
      kwarg = { value: value as JsonValue };
    } else {
      kwarg = readLiteral(where, param, value);
    }
    inputs[argument] = kwarg.value;
    kwargs.push({ name: param.name, ...kwarg });
  }
  return { inputs, kwargs };
}

function readLiteral(
  where: string,
  param: DeclaredParam,
  value: unknown,
): Pick<OperatorKwarg, "value" | "valueSchema"> {
  if (value instanceof Date) {
    if (param.format !== "date-time") {
      throw new TypeError(`${where} is a Date, but its params entry has no format "date-time"`);
    }
    if (Number.isNaN(value.getTime())) throw new TypeError(`${where} is an invalid Date`);
    return { value: value.toISOString(), valueSchema: { type: "string", format: "date-time" } };
  }
  const json: JsonValue = toPlainJson(value, where);
  if (param.format === "duration-seconds" && typeof json === "number") {
    return { value: json, valueSchema: { type: "number", format: "duration-seconds" } };
  }
  return { value: json };
}
