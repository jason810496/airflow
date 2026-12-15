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

// How a provider operator's arguments reach its class. A Python Dag's task, or a provider operator
// declared in a Dag definition, carries them in `ti_context.provider_operator.kwargs`, named the
// way Python names them. The lifecycle binds them as it binds `arg_bindings`, and reads each back
// under the TypeScript name `params` gives it.

import { ArgBindingFailure } from "./mapped-args.js";
import type { ArgBindings, TIProviderOperator } from "../generated/supervisor.js";
import type { OperatorParams } from "../sdk/operator.js";

/** The arguments of a provider operator, and the class path that names it in errors. */
export interface ProviderKwargs {
  readonly className: string;
  readonly kwargs: TIProviderOperator["kwargs"];
}

/**
 * The bindings to resolve, and the TypeScript-to-Python name of each argument the class declares.
 * A binding that names no argument of the class fails the task without a retry: the Dag was written
 * for another version of the operator, and a retry meets the same Dag.
 */
export function decodeProviderKwargs(
  { className, kwargs }: ProviderKwargs,
  params: OperatorParams,
): { readonly bindings: ArgBindings; readonly argNames: ReadonlyMap<string, string> } {
  const argNames = new Map(Object.entries(params).map(([argument, { name }]) => [argument, name]));
  const pythonNames = new Set(argNames.values());
  for (const binding of kwargs) {
    const name = "name" in binding ? binding.name : undefined;
    if (name === undefined || !pythonNames.has(name)) {
      throw new ArgBindingFailure(
        `Argument "${name ?? "(unnamed)"}" is not a parameter of ${className}; ` +
          `it takes ${[...pythonNames].join(", ") || "none"}`,
        "fail_without_retry",
      );
    }
  }
  return { bindings: kwargs, argNames };
}

// What Python's `datetime.isoformat()` writes, and what `Date.toISOString()` writes.
const DATE_TIME =
  /^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)(?:Z|([+-])(\d{2})(?::?(\d{2}))?)?$/i;

/**
 * An argument that takes a `Date`, read from the ISO string it was written as. A value without an
 * offset is UTC, as Airflow reads a naive datetime. `null` and `undefined` pass as they are.
 */
export function readDateTime(argument: string, value: unknown): Date | null | undefined {
  if (value === null || value === undefined || value instanceof Date) return value;
  const parsed = typeof value === "string" ? parseDateTime(value) : undefined;
  if (parsed === undefined) {
    throw new ArgBindingFailure(
      `Argument "${argument}" takes a date-time, but was given ${JSON.stringify(value)}`,
      "fail_without_retry",
    );
  }
  return parsed;
}

function parseDateTime(text: string): Date | undefined {
  const match = DATE_TIME.exec(text);
  if (match === null) return undefined;
  const [, date, time, sign, hours, minutes] = match;
  const offset = sign === undefined ? "Z" : `${sign}${hours}:${minutes ?? "00"}`;
  const parsed = new Date(`${date}T${time}${offset}`);
  return Number.isNaN(parsed.getTime()) ? undefined : parsed;
}
