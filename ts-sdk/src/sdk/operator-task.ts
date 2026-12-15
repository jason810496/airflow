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

// Declares an operator class under its Python class path, and builds the task a Dag adds from it.
// The runtime runs the class through the operator lifecycle (`coordinator/lifecycle.ts`).

import type { BaseOperator } from "./base-operator.js";
import { isPlainRecord, isTaskRef, type TaskInputs } from "./dag.js";
import { brandOperator, type Operator, type OperatorParams } from "./operator.js";

// The arguments of an operator as one object, which is empty for an operator that takes none.
type ArgsOf<TArgs extends object | void> = [TArgs] extends [void] ? Record<never, never> : TArgs;

/** What names an operator class the way its Python counterpart is named. */
export interface ProviderOperatorMeta<TArgs extends object | void> {
  /** The Python module of the operator's class path. */
  readonly module: string;
  /** The Python class name of the operator's class path. */
  readonly className: string;
  /** The Python argument name of each TypeScript argument. */
  readonly params: {
    readonly [K in keyof ArgsOf<TArgs>]-?: { readonly name: string; readonly required?: boolean };
  };
  /**
   * Python names of the arguments that are template fields. The Dag lists them as `template_fields`,
   * and the runtime renders a value the call passed for one before `preExecute`.
   */
  readonly templateFields?: readonly string[];
}

/** A task an operator class backs, which `dag.task(taskId, operatorTask, options)` adds to a Dag. */
export type OperatorTask<TResult = unknown> = Operator<void, TResult>;

/**
 * What `defineProviderOperator` returns: call it with the task's arguments to get the task. An
 * argument is a value, or the result of an upstream task, which draws an edge as a task's input does.
 */
export type ProviderOperator<TArgs extends object | void, TResult = unknown> =
  object extends TaskInputs<ArgsOf<TArgs>>
    ? (args?: TaskInputs<ArgsOf<TArgs>>) => OperatorTask<TResult>
    : (args: TaskInputs<ArgsOf<TArgs>>) => OperatorTask<TResult>;

/**
 * Declare an operator class, and get the function that builds its tasks.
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
 * The task takes its arguments here, not from the factory `dag.task` returns, which is called with
 * none. Its serialized `task_type` is `className`, and the arguments are bound to it by name.
 */
export function defineProviderOperator<TArgs extends object | void, TResult = unknown>(
  meta: ProviderOperatorMeta<TArgs>,
  operator: new () => BaseOperator<TArgs, TResult>,
): ProviderOperator<TArgs, TResult> {
  const declared = readMeta(meta);
  if (typeof operator !== "function") {
    throw new Error(
      `defineProviderOperator(...) for "${declared.className}" needs the operator class as its second argument`,
    );
  }
  const { className, module, params, templateFields } = declared;
  const build = (args?: TaskInputs<ArgsOf<TArgs>>): OperatorTask<TResult> =>
    brandOperator<OperatorTask<TResult>>({
      operatorName: className,
      taskType: className,
      requiresTaskId: true,
      label: className,
      taskIdExample: `dag.task("my_task", ${className}({ ... }))`,
      takesNoInputs: true,
      boundInputs: readCall(declared, args),
      lifecycle: { create: () => new operator(), params, templateFields },
      serialize: () => ({ _task_module: module, template_fields: [...templateFields] }),
      // A class-backed task runs through the lifecycle, which the runtime picks before `execute`.
      execute: (op) =>
        Promise.resolve(op.fail(`${className} runs through the operator lifecycle, not execute()`)),
    });
  return build as ProviderOperator<TArgs, TResult>;
}

interface DeclaredOperator {
  readonly module: string;
  readonly className: string;
  readonly params: OperatorParams;
  readonly templateFields: readonly string[];
}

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
  const declaredParams: Record<string, { readonly name: string; readonly required?: boolean }> = {};
  for (const [argument, param] of Object.entries(params)) {
    const name = isPlainRecord(param) ? param["name"] : undefined;
    if (typeof name !== "string" || name.length === 0) {
      throw new Error(`${label} needs the Python name of argument "${argument}"`);
    }
    if (pythonNames.has(name)) {
      throw new Error(`${label} gives two arguments the Python name "${name}"`);
    }
    pythonNames.add(name);
    declaredParams[argument] = Object.freeze(
      isPlainRecord(param) && param["required"] === true ? { name, required: true } : { name },
    );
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
  return {
    module,
    className,
    params: Object.freeze(declaredParams),
    templateFields: [...(templateFields as string[])],
  };
}

/** The arguments a task is called with: a plain copy, with an omitted optional argument left out. */
function readCall(declared: DeclaredOperator, args: unknown): Record<string, unknown> {
  const { className, params } = declared;
  if (args === undefined) args = {};
  // A reference is a plain object too, so `Scale(produce)` would otherwise read as a map of arguments.
  if (!isPlainRecord(args) || isTaskRef(args)) {
    throw new Error(`${className}(...) takes one object naming its arguments`);
  }
  const inputs: Record<string, unknown> = {};
  for (const [argument, value] of Object.entries(args)) {
    if (!Object.hasOwn(params, argument)) {
      throw new Error(
        `Unknown argument "${argument}" for ${className}(...); it takes ${Object.keys(params).join(", ") || "none"}`,
      );
    }
    if (value !== undefined) inputs[argument] = value;
  }
  for (const [argument, { required }] of Object.entries(params)) {
    if (required === true && !Object.hasOwn(inputs, argument)) {
      throw new Error(`${className}(...) needs the argument "${argument}"`);
    }
  }
  return inputs;
}
