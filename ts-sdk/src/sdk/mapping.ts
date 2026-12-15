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

// Task mapping: what `expand`, `expandKwargs` and `partial` take, as ts-sdk ADR-0004 spells them.
//
// A source built with `map`, `zip` or `concat` is a tree of the references it reads. Airflow's
// scheduler decides how many instances it gives, and its Python sidecar picks each instance's
// element, so the SDK only records the tree.

import { brand, hasBrand } from "./brand.js";
import type { JsonCompatible, JsonValue } from "./client-types.js";
import type { Node, RETURN_TYPE, TaskInputs, TaskRef } from "./dag.js";

/** Marks a mapped task's element type, as `RETURN_TYPE` marks a `TaskRef`'s value. */
declare const ELEMENT_TYPE: unique symbol;

/** A function `map` applies to one element. It may not be async. */
export type MapCallable<T, U> = (element: T) => U extends PromiseLike<unknown> ? never : U;

/**
 * A mapped task, with one instance per element it expands over.
 *
 * It goes on edges and into `expand`. Where an argument is typed `XComSequence<T>`, it is read as
 * a reduce and gives every instance's result, in map-index order.
 */
export interface MappedTaskRef<T = unknown> extends Node {
  /** Airflow task ID, including any TaskGroup prefix. */
  readonly taskId: string;
  /** @internal Never set; the element type, one instance's return value. */
  readonly [ELEMENT_TYPE]?: T;
  before(...downstream: readonly Node[]): MappedTaskRef<T>;
  after(...upstream: readonly Node[]): MappedTaskRef<T>;
  map<U>(fn: MapCallable<T, U>): MapSource<U>;
  zip<const S extends readonly Expandable[]>(...others: S): ZipSource<[T, ...ElementsOf<S>]>;
  zip<const S extends readonly Expandable[], F extends JsonValue>(
    ...others: [...S, ZipOptions<F>]
  ): ZipSource<[T | F, ...ElementsOrFill<S, F>]>;
  concat(...others: readonly Expandable<T>[]): ConcatSource<T>;
}

/** What `map` returns: only `map` again, so a `map()` stays outermost. */
export interface MapSource<T> {
  /** @internal Never set. */
  readonly [ELEMENT_TYPE]?: T;
  map<U>(fn: MapCallable<T, U>): MapSource<U>;
}

/**
 * What `zip` returns: `map`, and `concat` of sources whose element is the zipped tuple. It has no
 * `zip`, so a `zip()` never goes inside another.
 */
export interface ZipSource<T> {
  /** @internal Never set. */
  readonly [ELEMENT_TYPE]?: T;
  map<U>(fn: MapCallable<T, U>): MapSource<U>;
  concat(...others: readonly Expandable<T>[]): ZipConcatSource<T>;
}

/** What `concat` returns. A `zip` of it is a `ZipSource`. */
export interface ConcatSource<T> {
  /** @internal Never set. */
  readonly [ELEMENT_TYPE]?: T;
  map<U>(fn: MapCallable<T, U>): MapSource<U>;
  concat(...others: readonly Expandable<T>[]): ConcatSource<T>;
  zip<const S extends readonly Expandable[]>(...others: S): ZipSource<[T, ...ElementsOf<S>]>;
  zip<const S extends readonly Expandable[], F extends JsonValue>(
    ...others: [...S, ZipOptions<F>]
  ): ZipSource<[T | F, ...ElementsOrFill<S, F>]>;
}

/** What `concat` returns when a `zip` is among its sources: `map` and `concat`, and no `zip`. */
export interface ZipConcatSource<T> {
  /** @internal Never set. */
  readonly [ELEMENT_TYPE]?: T;
  map<U>(fn: MapCallable<T, U>): MapSource<U>;
  concat(...others: readonly Expandable<T>[]): ZipConcatSource<T>;
}

/** `padding` makes a `zip` as long as its longest source, standing in for the missing items. */
export interface ZipOptions<F extends JsonValue> {
  padding: F;
}

/** A value with elements: an array or a record. */
export type HasElements = readonly unknown[] | Readonly<Record<string, unknown>>;

/** An array's element, or a record's `[key, value]` pair. */
export type ElementOf<R> = R extends readonly (infer E)[]
  ? E
  : R extends Readonly<Record<infer K extends string, infer V>>
    ? [K, V]
    : never;

/** What `zip` and `concat` take: something with elements of `T`. A `map` or `zip` result is not. */
export type Expandable<T = unknown> = TaskRef<readonly T[]> | MappedTaskRef<T> | ConcatSource<T>;

/**
 * Each `zip` source's element type, in order. Read off the brands rather than the reference types,
 * whose own `zip` would make this type refer to itself.
 */
export type ElementsOf<S extends readonly unknown[]> = {
  [I in keyof S]: S[I] extends { readonly [RETURN_TYPE]?: infer R }
    ? ElementOf<R>
    : S[I] extends { readonly [ELEMENT_TYPE]?: infer E }
      ? E
      : never;
};

/** Each `zip` source's element type, or the padding type where that source runs out. */
export type ElementsOrFill<S extends readonly unknown[], F> = {
  [I in keyof S]: ElementsOf<[S[I]]>[0] | F;
};

/** What one expanded argument of type `T` can be given. */
export type ExpandSource<T> =
  | readonly JsonCompatible<T>[]
  | (T extends readonly [infer K extends string, infer V]
      ? Readonly<Record<K, JsonCompatible<V>>> | TaskRef<Readonly<Record<K, V>>>
      : never)
  | TaskRef<readonly T[]>
  | MappedTaskRef<T>
  | MapSource<T>
  | ZipSource<T>
  | ConcatSource<T>
  | ZipConcatSource<T>;

/** The inputs of an `expand` call: one source per expanded argument. */
export type ExpandInputs<TArgs> = { [K in keyof TArgs]: ExpandSource<TArgs[K]> };

/** What `expandKwargs` takes: elements that are each one instance's remaining arguments. */
export type KwargsSource<TArgs> =
  | readonly JsonCompatible<TArgs>[]
  | TaskRef<readonly TArgs[]>
  | MappedTaskRef<TArgs>
  | MapSource<TArgs>;

/** `never` for an argument type with no known keys, which turns every mapping method off. */
export type Keyed<TArgs> = string extends keyof TArgs ? never : TArgs;

/** What `partial` returns. Only expanding it calls the task. */
export interface PartialTask<TRest, TReturn> {
  /** `never` once `partial` has taken every argument, so `expand({})` does not compile. */
  expand(
    inputs: keyof TRest extends never ? never : ExpandInputs<TRest>,
  ): MappedTaskRef<Exclude<TReturn, undefined>>;
  expandKwargs(source: KwargsSource<TRest>): MappedTaskRef<Exclude<TReturn, undefined>>;
}

/** A task factory that can also be mapped: one instance per element it expands over. */
export interface MappableTaskFactory<TArgs extends object, TReturn> {
  (inputs: TaskInputs<TArgs>): TaskRef<TReturn>;
  expand(inputs: ExpandInputs<Keyed<TArgs>>): MappedTaskRef<Exclude<TReturn, undefined>>;
  expandKwargs(source: KwargsSource<Keyed<TArgs>>): MappedTaskRef<Exclude<TReturn, undefined>>;
  partial<const P extends Partial<TaskInputs<Keyed<TArgs>>>>(
    inputs: P & Record<Exclude<keyof P, keyof TArgs>, never>,
  ): PartialTask<Omit<TArgs, keyof P>, TReturn>;
}

/** Internal: a task's reference, as a leaf of a source tree. `owner` is the reference itself. */
export interface RefNode {
  readonly kind: "ref";
  readonly dagId: string;
  readonly taskId: string;
  readonly owner: object;
}

/** Internal: the tree a source records, by what it reads. */
export type SourceNode =
  | RefNode
  | {
      readonly kind: "map";
      readonly arg: SourceNode;
      readonly fns: readonly ((value: never) => unknown)[];
    }
  | {
      readonly kind: "zip";
      readonly args: readonly SourceNode[];
      readonly padding?: { readonly value: JsonValue };
    }
  | { readonly kind: "concat"; readonly args: readonly SourceNode[] };

const SOURCE_BRAND = "ExpandSource";
const MAPPED_TASK_REF_BRAND = "MappedTaskRef";
const sourceNodes = new WeakMap<object, SourceNode>();

/** Internal: whether `value` is a mapped task's reference. */
export function isMappedTaskRef(value: unknown): value is MappedTaskRef {
  return hasBrand(value, MAPPED_TASK_REF_BRAND);
}

/** Internal: whether `value` is a source `map`, `zip` or `concat` built. */
export function isSource(value: unknown): boolean {
  return hasBrand(value, SOURCE_BRAND);
}

/** Internal: the tree of a source or a reference, or `undefined` for anything else. */
export function getSourceNode(value: unknown): SourceNode | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  return sourceNodes.get(value);
}

/** Internal: a function `map` was given, as the runtime applies it to one element. */
export type MapFunction = (element: never) => unknown;

/**
 * Internal: the functions of the outermost `map` of an expand source, in call order. None for a
 * source that has no `map`, and for anything that is not a source.
 */
export function getMapFunctions(source: unknown): readonly MapFunction[] {
  const node = getSourceNode(source);
  return node?.kind === "map" ? node.fns : [];
}

/** Internal: every task reference a source reads, in the order it reads them. */
export function getSourceRefs(node: SourceNode): RefNode[] {
  switch (node.kind) {
    case "ref":
      return [node];
    case "map":
      return getSourceRefs(node.arg);
    case "zip":
    case "concat":
      return node.args.flatMap(getSourceRefs);
  }
}

/** Internal: brand a mapped task's reference, and give it the methods a source has. */
export function makeMappedTaskRef<T>(
  ref: Omit<MappedTaskRef<T>, "map" | "zip" | "concat">,
): MappedTaskRef<T> {
  const mapped = { ...ref } as MappedTaskRef<T>;
  addSourceMethods(mapped, { kind: "ref", dagId: ref.dagId, taskId: ref.taskId, owner: mapped });
  brand(mapped, MAPPED_TASK_REF_BRAND);
  return mapped;
}

/** Internal: give a `TaskRef` the `map`, `zip` and `concat` of a reference whose value has elements. */
export function addSourceMethods(target: object, node: SourceNode): void {
  sourceNodes.set(target, node);
  Object.assign(target, {
    map: (fn: unknown) => makeSource(mapNode(node, fn)),
    zip: (...others: unknown[]) => makeSource(zipNode(node, others)),
    concat: (...others: unknown[]) => makeSource(concatNode(node, others)),
  });
}

/**
 * A `map` result offers `map`, a `zip` or `concat` result also `concat`. A `zip` is offered only
 * where none sits inside the source yet, so a `zip()` never ends up inside another.
 */
function makeSource(node: SourceNode): object {
  const source: Record<string, unknown> = {
    map: (fn: unknown) => makeSource(mapNode(node, fn)),
  };
  if (node.kind === "zip" || node.kind === "concat") {
    source["concat"] = (...others: unknown[]) => makeSource(concatNode(node, others));
  }
  if (node.kind === "concat" && !containsZip(node)) {
    source["zip"] = (...others: unknown[]) => makeSource(zipNode(node, others));
  }
  sourceNodes.set(source, node);
  brand(source, SOURCE_BRAND);
  return Object.freeze(source);
}

function mapNode(node: SourceNode, fn: unknown): SourceNode {
  if (typeof fn !== "function") {
    throw new TypeError(`map() takes a function of one element, not ${typeof fn}`);
  }
  if (fn.constructor?.name === "AsyncFunction") {
    throw new TypeError("map() takes a synchronous function; a map callable cannot be async");
  }
  const callable = fn as (value: never) => unknown;
  // Chained map() calls are one wrapper with several callables, applied in order.
  if (node.kind === "map") return { kind: "map", arg: node.arg, fns: [...node.fns, callable] };
  return { kind: "map", arg: node, fns: [callable] };
}

function zipNode(node: SourceNode, others: unknown[]): SourceNode {
  const last = others.at(-1);
  let padding: { value: JsonValue } | undefined;
  if (typeof last === "object" && last !== null && !getSourceNode(last) && "padding" in last) {
    others = others.slice(0, -1);
    const value = (last as { padding: unknown }).padding;
    if (value === undefined) {
      throw new TypeError(
        "zip() padding cannot be undefined, which has no JSON form; pad with null",
      );
    }
    padding = { value: value as JsonValue };
  }
  if (others.length === 0) throw new TypeError("zip() needs at least one other source to zip with");
  const args = [node, ...others.map((other) => expandableNode(other, "zip()"))];
  if (args.some(containsZip)) {
    throw new TypeError(
      "zip() cannot take a source with a zip() inside it; zip every source in one call",
    );
  }
  return padding === undefined ? { kind: "zip", args } : { kind: "zip", args, padding };
}

function concatNode(node: SourceNode, others: unknown[]): SourceNode {
  if (others.length === 0) throw new TypeError("concat() needs at least one other source");
  const head = node.kind === "concat" ? node.args : [node];
  return {
    kind: "concat",
    args: [...head, ...others.map((other) => expandableNode(other, "concat()"))],
  };
}

function containsZip(node: SourceNode): boolean {
  switch (node.kind) {
    case "zip":
      return true;
    case "map":
      return containsZip(node.arg);
    case "concat":
      return node.args.some(containsZip);
    case "ref":
      return false;
  }
}

function expandableNode(value: unknown, method: string): SourceNode {
  const node = getSourceNode(value);
  if (node === undefined || node.kind === "map" || node.kind === "zip") {
    throw new TypeError(
      `${method} takes a task's reference or a concat() result, not ` +
        (node === undefined ? `${typeof value}` : "a map() or zip() result; call map() last"),
    );
  }
  return node;
}
