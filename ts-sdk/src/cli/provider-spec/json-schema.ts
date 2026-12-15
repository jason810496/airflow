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

// Turns the TypeScript type of an operator argument into the JSON Schema that the operator spec holds
// (core ADR-0025). The mapping is the reverse of `scripts/generate-providers.mjs`, and a type that
// JSON cannot carry throws `Unsupported`, so the caller can leave out an optional argument or name a
// required one in an error.

import type ts from "typescript";

export type TypeScript = typeof ts;

export type JsonType = "string" | "number" | "boolean" | "array" | "object" | "null";

/** The JSON Schema keywords a spec uses, in the order a spec writes them. */
export interface Schema {
  type?: JsonType | JsonType[];
  format?: "date-time" | "duration-seconds";
  enum?: (string | number | boolean | null)[];
  items?: Schema;
  prefixItems?: Schema[];
  minItems?: number;
  maxItems?: number;
  properties?: Record<string, Schema>;
  required?: string[];
  additionalProperties?: Schema;
  anyOf?: Schema[];
  default?: unknown;
}

/** The type has no JSON form. The message says why, such as "a function". */
export class Unsupported extends Error {}

export interface TypeContext {
  readonly ts: TypeScript;
  readonly program: ts.Program;
  readonly checker: ts.TypeChecker;
}

// A type this deep is a recursive one, which a spec cannot spell out.
const MAX_DEPTH = 6;
const ALL_JSON_TYPES: readonly JsonType[] = [
  "string",
  "number",
  "boolean",
  "null",
  "array",
  "object",
];

/**
 * The JSON Schema of `type`. A union keeps the members that JSON can carry, `undefined` is dropped,
 * and a `Date` is a date-time string. The format of a `Date` is only kept at the top of an argument,
 * which the caller checks.
 */
export function describeType(ctx: TypeContext, type: ts.Type, depth = 0): Schema {
  const { ts, checker } = ctx;
  const flags = type.flags;
  if (depth > MAX_DEPTH) return {};
  if (flags & (ts.TypeFlags.Any | ts.TypeFlags.Unknown)) return {};
  if (flags & ts.TypeFlags.Null) return { type: "null" };
  if (flags & ts.TypeFlags.Boolean) return { type: "boolean" };
  if (flags & ts.TypeFlags.BooleanLiteral) {
    return { type: "boolean", enum: [checker.typeToString(type) === "true"] };
  }
  if (type.isStringLiteral()) return { type: "string", enum: [type.value] };
  if (type.isNumberLiteral()) {
    return Number.isInteger(type.value)
      ? { type: "number", enum: [type.value] }
      : { type: "number" };
  }
  if (flags & ts.TypeFlags.StringLike) return { type: "string" };
  if (flags & ts.TypeFlags.NumberLike) return { type: "number" };
  if (type.isUnion()) return describeUnion(ctx, type, depth);
  if (flags & ts.TypeFlags.NonPrimitive) return { type: "object" };
  if (flags & (ts.TypeFlags.Object | ts.TypeFlags.Intersection)) {
    return describeObject(ctx, type, depth);
  }
  throw new Unsupported(`\`${checker.typeToString(type)}\` has no JSON form`);
}

function describeNested(ctx: TypeContext, type: ts.Type, depth: number): Schema {
  const schema = describeType(ctx, type, depth + 1);
  if (hasFormat(schema)) {
    throw new Unsupported("a Date is only supported as a whole argument, not inside another type");
  }
  return schema;
}

function hasFormat(schema: Schema): boolean {
  const children = [
    ...(schema.anyOf ?? []),
    ...(schema.prefixItems ?? []),
    ...Object.values(schema.properties ?? {}),
    ...(schema.items ? [schema.items] : []),
    ...(schema.additionalProperties ? [schema.additionalProperties] : []),
  ];
  return schema.format !== undefined || children.some(hasFormat);
}

function describeUnion(ctx: TypeContext, type: ts.UnionType, depth: number): Schema {
  const options: Schema[] = [];
  let skipped: Unsupported | undefined;
  for (const member of type.types) {
    if (member.flags & (ctx.ts.TypeFlags.Undefined | ctx.ts.TypeFlags.Void)) continue;
    try {
      options.push(describeType(ctx, member, depth));
    } catch (error) {
      if (!(error instanceof Unsupported)) throw error;
      skipped ??= error;
    }
  }
  if (options.length === 0) throw skipped ?? new Unsupported("has no JSON form");
  return mergeOptions(options);
}

const isPlain = (option: Schema, name?: JsonType): boolean =>
  Object.keys(option).length === 1 &&
  option.type !== undefined &&
  (name === undefined || option.type === name);

function mergeEnums(options: Schema[]): Schema[] {
  const merged: Schema[] = [];
  for (const option of options) {
    const same = merged.find(
      (other) =>
        other.enum !== undefined && option.enum !== undefined && other.type === option.type,
    );
    if (same?.enum && option.enum) {
      same.enum = [...new Set([...same.enum, ...option.enum])];
    } else {
      merged.push({ ...option, ...(option.enum && { enum: [...option.enum] }) });
    }
  }
  // Both booleans are the boolean type. The compiler orders literals by when it met them, so the
  // members are sorted to keep the spec the same when unrelated code changes.
  return merged.map((option) =>
    option.type === "boolean" && option.enum?.length === 2
      ? { type: "boolean" }
      : option.enum
        ? { ...option, enum: [...option.enum].sort(compareLiterals) }
        : option,
  );
}

const compareLiterals = (
  a: string | number | boolean | null,
  b: string | number | boolean | null,
): number => (a === b ? 0 : (a as number) < (b as number) ? -1 : 1);

function rank(option: Schema): string {
  const type = Array.isArray(option.type) ? option.type.join() : (option.type ?? "");
  return `${type === "null" ? "z" : ""}${type}`;
}

/** One schema for the members of a union, listed in an order that does not depend on the compiler. */
function mergeOptions(members: Schema[]): Schema {
  const options = mergeEnums(members).filter(
    (option, index, all) =>
      all.findIndex((other) => JSON.stringify(other) === JSON.stringify(option)) === index,
  );
  if (options.some((option) => Object.keys(option).length === 0)) return {};
  if (
    options.some((option) => option.format === "date-time") &&
    options.some((o) => isPlain(o, "string"))
  ) {
    throw new Unsupported("a Date next to a string is not supported");
  }
  // A plain type already holds its own enum.
  const kept = options.filter(
    (option) =>
      !(
        option.enum !== undefined &&
        options.some((other) => isPlain(other, option.type as JsonType))
      ),
  );
  const nonNull = kept.filter((option) => !isPlain(option, "null"));
  const hasNull = nonNull.length < kept.length;
  const [only] = nonNull;
  if (only === undefined) return { type: "null" };
  if (nonNull.length === 1 && typeof only.type === "string") {
    if (!hasNull) return only;
    return { ...only, type: [only.type, "null"], ...(only.enum && { enum: [...only.enum, null] }) };
  }
  const types = nonNull.every((option) => isPlain(option))
    ? [...new Set(nonNull.flatMap((option) => option.type as JsonType[] | JsonType))]
    : undefined;
  if (types !== undefined) {
    const all = hasNull ? [...types, "null" as const] : types;
    if (ALL_JSON_TYPES.every((name) => all.includes(name))) return {};
    return { type: [...types.sort(), ...(hasNull ? (["null"] as const) : [])] };
  }
  const sorted = nonNull.sort(
    (a, b) => rank(a).localeCompare(rank(b)) || JSON.stringify(a).localeCompare(JSON.stringify(b)),
  );
  return { anyOf: [...sorted, ...(hasNull ? [{ type: "null" as const }] : [])] };
}

function describeObject(ctx: TypeContext, type: ts.Type, depth: number): Schema {
  const { ts, checker, program } = ctx;
  const symbol = type.getSymbol();
  const objectFlags = (type as ts.ObjectType).objectFlags ?? 0;
  const declaredIn = (check: (file: ts.SourceFile) => boolean) =>
    symbol?.declarations?.some((declaration) => check(declaration.getSourceFile())) === true;
  const inLibrary = declaredIn(
    (file) =>
      program.isSourceFileDefaultLibrary(file) ||
      program.isSourceFileFromExternalLibrary(file) ||
      file.isDeclarationFile,
  );

  if (symbol?.getName() === "Date" && inLibrary) return { type: "string", format: "date-time" };
  if (checker.isArrayType(type)) {
    const [element] = checker.getTypeArguments(type as ts.TypeReference);
    const items = element === undefined ? {} : describeNested(ctx, element, depth);
    return Object.keys(items).length === 0 ? { type: "array" } : { type: "array", items };
  }
  if (checker.isTupleType(type)) {
    const reference = type as ts.TupleTypeReference;
    if (reference.target.elementFlags.some((flag) => flag !== ts.ElementFlags.Required)) {
      throw new Unsupported("a tuple with an optional or rest element");
    }
    const members = checker.getTypeArguments(reference);
    return {
      type: "array",
      prefixItems: members.map((member) => describeNested(ctx, member, depth)),
      minItems: members.length,
      maxItems: members.length,
    };
  }
  if (type.getCallSignatures().length > 0 || type.getConstructSignatures().length > 0) {
    throw new Unsupported("a function");
  }
  const structural = (objectFlags & (ts.ObjectFlags.Mapped | ts.ObjectFlags.Anonymous)) !== 0;
  if (symbol && !structural && (inLibrary || (symbol.flags & ts.SymbolFlags.Class) !== 0)) {
    throw new Unsupported(`\`${checker.typeToString(type)}\`, which is not a plain object`);
  }
  if (type.isIntersection() && !type.types.every((member) => member.flags & ts.TypeFlags.Object)) {
    throw new Unsupported("an intersection that is not made of object types");
  }

  const properties = checker.getPropertiesOfType(type);
  const indexes = checker.getIndexInfosOfType(type);
  if (properties.length > 0 && indexes.length > 0) {
    throw new Unsupported("an object with both named properties and an index signature");
  }
  if (indexes.length > 0) {
    const [index] = indexes;
    if (indexes.length > 1 || index === undefined || !(index.keyType.flags & ts.TypeFlags.String)) {
      throw new Unsupported("an index signature that is not keyed by string");
    }
    const values = describeNested(ctx, index.type, depth);
    return Object.keys(values).length === 0
      ? { type: "object" }
      : { type: "object", additionalProperties: values };
  }
  if (properties.length === 0) return { type: "object" };
  const described: Record<string, Schema> = {};
  const required: string[] = [];
  for (const property of properties) {
    try {
      described[property.getName()] = describeNested(ctx, checker.getTypeOfSymbol(property), depth);
    } catch (error) {
      if (error instanceof Unsupported) {
        throw new Unsupported(`property "${property.getName()}" is ${error.message}`, {
          cause: error,
        });
      }
      throw error;
    }
    if (!(property.flags & ts.SymbolFlags.Optional)) required.push(property.getName());
  }
  return { type: "object", properties: described, ...(required.length > 0 && { required }) };
}
