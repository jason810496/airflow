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

// Reads the operators of a provider from its TypeScript source. Each `defineProviderOperator<TArgs>(meta,
// Class?)` call gives one operator: `meta` is read from the source as written, and `TArgs` is resolved
// with the type checker into the JSON Schema of its arguments (core ADR-0026, TS ADR-0011).

import path from "node:path";
import type ts from "typescript";

import {
  describeType,
  Unsupported,
  type Schema,
  type TypeContext,
  type TypeScript,
} from "./json-schema.js";

/** The provider cannot be written to a spec. The message names the file, the line and the problem. */
export class ProviderSpecError extends Error {}

export const SPEC_VERSION = "1.0";
const DEFINE = "defineProviderOperator";
const FORMATS = ["date-time", "duration-seconds"] as const;
type Format = (typeof FORMATS)[number];

export interface OperatorSpec {
  is_sensor: boolean;
  can_skip_downstream: boolean;
  ui_color?: string;
  ui_fgcolor?: string;
  template_fields: string[];
  args: Schema & { type: "object"; properties: Record<string, Schema> };
}

export interface ProviderSpec {
  spec_version: string;
  /** The npm package that implements the operators. */
  package: string;
  version: string;
  /** By the Python class path. */
  operators: Record<string, OperatorSpec>;
}

export interface ProviderSpecResult {
  readonly spec: ProviderSpec;
  /** Arguments left out of the spec, one line each. */
  readonly notes: readonly string[];
}

interface Param {
  readonly key: string;
  readonly name: string;
  readonly required: boolean;
  readonly format: Format | undefined;
  readonly node: ts.Node;
}

interface Meta {
  readonly module: string;
  readonly className: string;
  readonly params: readonly Param[];
  readonly templateFields: readonly string[];
  readonly isSensor: boolean;
  readonly canSkipDownstream: boolean;
  readonly uiColor: string | undefined;
  readonly uiFgcolor: string | undefined;
}

interface Reader {
  readonly ctx: TypeContext;
  readonly projectDir: string;
}

function locate({ projectDir }: Reader, node: ts.Node): string {
  const file = node.getSourceFile();
  const { line, character } = file.getLineAndCharacterOfPosition(node.getStart(file));
  return `${path.relative(projectDir, file.fileName).split(path.sep).join("/")}:${line + 1}:${character + 1}`;
}

function unwrap(ts: TypeScript, expression: ts.Expression): ts.Expression {
  let current = expression;
  while (
    ts.isParenthesizedExpression(current) ||
    ts.isAsExpression(current) ||
    ts.isSatisfiesExpression(current) ||
    ts.isTypeAssertionExpression(current)
  ) {
    current = current.expression;
  }
  return current;
}

/** The members of an object literal by name. A member that a name cannot be read from is an error. */
function readFields(
  reader: Reader,
  literal: ts.ObjectLiteralExpression,
  what: string,
): Map<string, ts.Expression> {
  const { ts } = reader.ctx;
  const fields = new Map<string, ts.Expression>();
  for (const member of literal.properties) {
    const name = member.name;
    if (
      !ts.isPropertyAssignment(member) ||
      name === undefined ||
      !(ts.isIdentifier(name) || ts.isStringLiteralLike(name))
    ) {
      throw new ProviderSpecError(
        `${locate(reader, member)}: ${what} must be an object literal of plain \`name: value\` members, ` +
          "so the spec can read it from the source",
      );
    }
    fields.set(name.text, unwrap(ts, member.initializer));
  }
  return fields;
}

function readObject(
  reader: Reader,
  expression: ts.Expression | undefined,
  what: string,
): ts.ObjectLiteralExpression {
  if (expression === undefined || !reader.ctx.ts.isObjectLiteralExpression(expression)) {
    throw new ProviderSpecError(
      `${expression ? locate(reader, expression) : "defineProviderOperator"}: ${what} must be an object literal`,
    );
  }
  return expression;
}

function readString(
  reader: Reader,
  expression: ts.Expression | undefined,
  what: string,
): string | undefined {
  if (expression === undefined) return undefined;
  if (!reader.ctx.ts.isStringLiteralLike(expression)) {
    throw new ProviderSpecError(`${locate(reader, expression)}: ${what} must be a string literal`);
  }
  return expression.text;
}

function readBoolean(reader: Reader, expression: ts.Expression | undefined, what: string): boolean {
  if (expression === undefined) return false;
  const { ts } = reader.ctx;
  if (expression.kind === ts.SyntaxKind.TrueKeyword) return true;
  if (expression.kind === ts.SyntaxKind.FalseKeyword) return false;
  throw new ProviderSpecError(`${locate(reader, expression)}: ${what} must be true or false`);
}

function readMeta(reader: Reader, call: ts.CallExpression): Meta {
  const { ts } = reader.ctx;
  const fields = readFields(
    reader,
    readObject(reader, call.arguments[0] && unwrap(ts, call.arguments[0]), "the meta argument"),
    "the meta argument",
  );
  const need = (name: string): string => {
    const value = readString(reader, fields.get(name), `\`${name}\``);
    if (value === undefined) {
      throw new ProviderSpecError(`${locate(reader, call)}: the meta argument needs \`${name}\``);
    }
    return value;
  };
  const module = need("module");
  const className = need("className");

  const paramsLiteral = readObject(reader, fields.get("params"), "`params`");
  const params: Param[] = [];
  const pythonNames = new Set<string>();
  for (const [key, value] of readFields(reader, paramsLiteral, "`params`")) {
    const entry = readFields(
      reader,
      readObject(reader, value, `\`params.${key}\``),
      `\`params.${key}\``,
    );
    const name = readString(reader, entry.get("name"), `\`params.${key}.name\``);
    if (name === undefined) {
      throw new ProviderSpecError(
        `${locate(reader, value)}: \`params.${key}\` needs the Python \`name\``,
      );
    }
    if (pythonNames.has(name)) {
      throw new ProviderSpecError(
        `${locate(reader, value)}: two arguments of ${className} are named "${name}"`,
      );
    }
    pythonNames.add(name);
    const format = readString(reader, entry.get("format"), `\`params.${key}.format\``);
    if (format !== undefined && !FORMATS.includes(format as Format)) {
      throw new ProviderSpecError(
        `${locate(reader, value)}: \`params.${key}.format\` is "date-time" or "duration-seconds", not "${format}"`,
      );
    }
    params.push({
      key,
      name,
      required: readBoolean(reader, entry.get("required"), `\`params.${key}.required\``),
      format: format as Format | undefined,
      node: value,
    });
  }

  let templateFields: string[] = [];
  const templateNode = fields.get("templateFields");
  if (templateNode !== undefined) {
    if (!ts.isArrayLiteralExpression(templateNode)) {
      throw new ProviderSpecError(
        `${locate(reader, templateNode)}: \`templateFields\` must be an array of strings`,
      );
    }
    templateFields = templateNode.elements.map(
      (element) => readString(reader, unwrap(ts, element), "a template field") as string,
    );
    for (const field of templateFields) {
      if (!pythonNames.has(field)) {
        throw new ProviderSpecError(
          `${locate(reader, templateNode)}: template field "${field}" of ${className} is not the Python name of an argument`,
        );
      }
    }
  }
  return {
    module,
    className,
    params,
    templateFields: [...new Set(templateFields)].sort(),
    isSensor: readBoolean(reader, fields.get("isSensor"), "`isSensor`"),
    canSkipDownstream: readBoolean(reader, fields.get("canSkipDownstream"), "`canSkipDownstream`"),
    uiColor: readString(reader, fields.get("uiColor"), "`uiColor`"),
    uiFgcolor: readString(reader, fields.get("uiFgcolor"), "`uiFgcolor`"),
  };
}

function isDefineCall(ctx: TypeContext, node: ts.Node): node is ts.CallExpression {
  const { ts, checker } = ctx;
  if (!ts.isCallExpression(node)) return false;
  const callee = node.expression;
  const name = ts.isIdentifier(callee)
    ? callee
    : ts.isPropertyAccessExpression(callee)
      ? callee.name
      : undefined;
  if (name === undefined) return false;
  const symbol = checker.getSymbolAtLocation(name);
  const target =
    symbol && symbol.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(symbol) : symbol;
  // An import that does not resolve is the symbol "unknown", so the name as written decides.
  if (target !== undefined && target.getName() !== "unknown") return target.getName() === DEFINE;
  return name.text === DEFINE;
}

function findDefineCalls(ctx: TypeContext, file: ts.SourceFile): ts.CallExpression[] {
  const calls: ts.CallExpression[] = [];
  const visit = (node: ts.Node): void => {
    if (isDefineCall(ctx, node)) calls.push(node);
    ctx.ts.forEachChild(node, visit);
  };
  visit(file);
  return calls;
}

function readDefault(reader: Reader, property: ts.Symbol): unknown {
  const { ts } = reader.ctx;
  const declaration = property.valueDeclaration;
  const tag =
    declaration &&
    ts.getJSDocTags(declaration).find((candidate) => candidate.tagName.text === "default");
  if (tag === undefined) return undefined;
  const text = (ts.getTextOfJSDocComment(tag.comment) ?? "").trim().replace(/^`([\s\S]*)`$/, "$1");
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    value = null;
  }
  if (value === null || !["string", "number", "boolean", "object"].includes(typeof value)) {
    throw new ProviderSpecError(
      `${locate(reader, tag)}: @default must be a JSON string, number, boolean or array, such as \`"aws_default"\` or \`false\``,
    );
  }
  return value;
}

/** Checks `params[k].format` against the type, and puts the format into the schema. */
function applyFormat(param: Param, schema: Schema, where: string): Schema {
  const isDate = schema.format === "date-time";
  if (isDate && param.format !== "date-time") {
    throw new ProviderSpecError(
      `${where} is a Date, so \`params.${param.key}\` needs \`format: "date-time"\``,
    );
  }
  if (param.format === undefined) return schema;
  if (param.format === "date-time") {
    if (!isDate)
      throw new ProviderSpecError(`${where} has \`format: "date-time"\` but no Date type`);
    return schema;
  }
  const types = Array.isArray(schema.type) ? schema.type : [schema.type];
  const plainNumber =
    schema.enum === undefined &&
    schema.anyOf === undefined &&
    types.every((type) => type === "number" || type === "null");
  if (!plainNumber || !types.includes("number")) {
    throw new ProviderSpecError(
      `${where} has \`format: "duration-seconds"\`, which needs a number type`,
    );
  }
  const { type, ...rest } = schema;
  return { type, format: "duration-seconds", ...rest };
}

function buildOperator(
  reader: Reader,
  call: ts.CallExpression,
  notes: string[],
): [string, OperatorSpec] {
  const { ctx } = reader;
  const { ts, checker } = ctx;
  const meta = readMeta(reader, call);
  const operatorName = `${meta.module}.${meta.className}`;
  const typeNode = call.typeArguments?.[0];
  if (typeNode === undefined) {
    throw new ProviderSpecError(
      `${locate(reader, call)}: ${operatorName} needs its arguments type as a type argument, ` +
        `such as ${DEFINE}<${meta.className}Args>(...), so the spec can read it`,
    );
  }
  const properties = new Map(
    checker
      .getPropertiesOfType(checker.getTypeFromTypeNode(typeNode))
      .map((symbol) => [symbol.getName(), symbol]),
  );
  for (const key of properties.keys()) {
    if (!meta.params.some((param) => param.key === key)) {
      throw new ProviderSpecError(
        `${locate(reader, call)}: argument "${key}" of ${operatorName} is not in \`params\`; give it a Python name`,
      );
    }
  }

  const described: Record<string, Schema> = {};
  const required: string[] = [];
  for (const param of meta.params) {
    const symbol = properties.get(param.key);
    if (symbol === undefined) {
      throw new ProviderSpecError(
        `${locate(reader, param.node)}: \`params\` of ${operatorName} has "${param.key}", which its arguments type does not have`,
      );
    }
    const declaration = symbol.valueDeclaration ?? param.node;
    const where = `${locate(reader, declaration)}: argument "${param.key}" of ${operatorName}`;
    if (param.required === ((symbol.flags & ts.SymbolFlags.Optional) !== 0)) {
      throw new ProviderSpecError(
        `${where} is ${param.required ? "required in `params` but optional" : "optional in `params` but required"} in its type`,
      );
    }
    const type = checker.getTypeOfSymbol(symbol);
    let schema: Schema;
    try {
      schema = applyFormat(param, describeType(ctx, type), where);
    } catch (error) {
      if (!(error instanceof Unsupported)) throw error;
      if (param.required) {
        throw new ProviderSpecError(
          `${where} has type \`${checker.typeToString(type)}\`, which JSON cannot carry: ${error.message}`,
          { cause: error },
        );
      }
      notes.push(`${where} is left out of the spec: ${error.message}`);
      continue;
    }
    const defaultValue = readDefault(reader, symbol);
    if (defaultValue !== undefined) {
      if (param.required)
        throw new ProviderSpecError(`${where} is required, so it has no @default`);
      schema = { ...schema, default: defaultValue };
    }
    described[param.name] = schema;
    if (param.required) required.push(param.name);
  }

  return [
    operatorName,
    {
      is_sensor: meta.isSensor,
      can_skip_downstream: meta.canSkipDownstream,
      ...(meta.uiColor !== undefined && { ui_color: meta.uiColor }),
      ...(meta.uiFgcolor !== undefined && { ui_fgcolor: meta.uiFgcolor }),
      template_fields: [...meta.templateFields],
      args: { type: "object", properties: described, ...(required.length > 0 && { required }) },
    },
  ];
}

export interface ReadProviderOptions {
  readonly ts: TypeScript;
  readonly program: ts.Program;
  readonly projectDir: string;
  readonly packageName: string;
  readonly version: string;
}

/** The spec of every `defineProviderOperator` call in the project's own sources. */
export function readProviderSpec({
  ts,
  program,
  projectDir,
  packageName,
  version,
}: ReadProviderOptions): ProviderSpecResult {
  const ctx: TypeContext = { ts, program, checker: program.getTypeChecker() };
  const reader: Reader = { ctx, projectDir };
  const notes: string[] = [];
  const operators = new Map<string, OperatorSpec>();
  const files = program
    .getSourceFiles()
    .filter((file) => {
      if (file.isDeclarationFile || program.isSourceFileFromExternalLibrary(file)) return false;
      // The provider's own sources: what the project holds, other than what it installed.
      const relative = path.relative(projectDir, file.fileName).split(path.sep);
      return relative[0] !== ".." && !relative.includes("node_modules");
    })
    .sort((a, b) => a.fileName.localeCompare(b.fileName));
  for (const file of files) {
    for (const call of findDefineCalls(ctx, file)) {
      const [operatorName, operator] = buildOperator(reader, call, notes);
      if (operators.has(operatorName)) {
        throw new ProviderSpecError(`${locate(reader, call)}: ${operatorName} is defined twice`);
      }
      operators.set(operatorName, operator);
    }
  }
  if (operators.size === 0) {
    throw new ProviderSpecError(
      `${projectDir}: no ${DEFINE} call found in the sources of the tsconfig`,
    );
  }
  const sorted = [...operators].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  return {
    spec: {
      spec_version: SPEC_VERSION,
      package: packageName,
      version,
      operators: Object.fromEntries(sorted),
    },
    notes,
  };
}
