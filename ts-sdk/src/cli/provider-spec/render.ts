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

// Writes a spec as the Python spec generator does (`generate_operator_specs.py`): two-space indent,
// and one line for each argument, so a changed argument is a one-line diff.

import type { OperatorSpec, ProviderSpec } from "./extract.js";

class Inline {
  constructor(readonly value: unknown) {}
}

/** JSON on one line as Python's `json.dumps` writes it: `{"a": 1, "b": [2, 3]}`. */
function inlineJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(inlineJson).join(", ")}]`;
  if (value !== null && typeof value === "object") {
    const members = Object.entries(value).map(
      ([key, item]) => `${JSON.stringify(key)}: ${inlineJson(item)}`,
    );
    return `{${members.join(", ")}}`;
  }
  return JSON.stringify(value);
}

function pretty(value: unknown, depth = 0): string {
  if (value instanceof Inline) return inlineJson(value.value);
  const pad = "  ".repeat(depth + 1);
  const close = "  ".repeat(depth);
  if (Array.isArray(value)) {
    if (value.length === 0) return "[]";
    return `[\n${value.map((item) => pad + pretty(item, depth + 1)).join(",\n")}\n${close}]`;
  }
  if (value !== null && typeof value === "object") {
    const entries = Object.entries(value);
    if (entries.length === 0) return "{}";
    const members = entries.map(
      ([key, item]) => `${pad}${JSON.stringify(key)}: ${pretty(item, depth + 1)}`,
    );
    return `{\n${members.join(",\n")}\n${close}}`;
  }
  return JSON.stringify(value);
}

function shape(operator: OperatorSpec): unknown {
  const { properties, required, ...args } = operator.args;
  return {
    ...operator,
    template_fields: new Inline(operator.template_fields),
    args: {
      ...args,
      properties: Object.fromEntries(
        Object.entries(properties).map(([name, schema]) => [name, new Inline(schema)]),
      ),
      ...(required && { required: new Inline(required) }),
    },
  };
}

/** The text of the `operator-spec.json` of `spec`. */
export function renderProviderSpec(spec: ProviderSpec): string {
  const operators = Object.fromEntries(
    Object.entries(spec.operators).map(([classPath, operator]) => [classPath, shape(operator)]),
  );
  return `${pretty({ ...spec, operators })}\n`;
}
