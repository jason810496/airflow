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

// Assets, aliases, references and the conditions that combine them, as a Python Dag declares
// them. Each object holds the form Python's `encode_asset_like` writes, with the URI as the
// author wrote it: Airflow normalizes it when it parses the Dag, so an asset has the same key
// whichever language defines it. The SDK checks what needs no Python, as Python's `Asset` does.

import { brand, DUPLICATE_COPY_HINT, hasBrand } from "./brand.js";
import type { JsonObject, JsonValue } from "./client-types.js";
import { isPlainRecord } from "./dag.js";
import { deepFreezeJson } from "./frozen-json.js";
import { describeType, toPlainJson } from "./plain-json.js";
import { readTriggerRef, type TriggerRef } from "./trigger-ref.js";

/** The `extra` of an asset: a JSON object of anything worth knowing about it. */
export type AssetExtra = JsonObject;

/** Which teams may produce and consume an asset. Left out, an asset has Python's defaults. */
export interface AssetAccessControl {
  /** Teams that may produce the asset. Default: none. */
  readonly producerTeams?: readonly string[];
  /** Teams that may consume the asset. Default: unset. */
  readonly consumerTeams?: readonly string[];
  /** Whether a Dag outside every team may use the asset. Default: true. */
  readonly allowGlobal?: boolean;
}

/** What `new Asset()` takes. A name or a URI is required, and the other defaults to it. */
export interface AssetOptions {
  readonly name?: string;
  readonly uri?: string;
  /** Default: `"asset"`. */
  readonly group?: string;
  readonly extra?: AssetExtra;
  /** Triggers that queue an asset event when they fire, with no task producing it. */
  readonly watchers?: readonly AssetWatcher[];
  readonly accessControl?: AssetAccessControl;
}

/** What `new AssetWatcher()` takes. */
export interface AssetWatcherOptions {
  /** Names the watch. It identifies the watcher among those of one asset. */
  readonly name: string;
  /** The Python trigger to wait on, from `triggerRef()`. It must be a `BaseEventTrigger`. */
  readonly trigger: TriggerRef;
}

/** What `new AssetAlias()` takes. */
export interface AssetAliasOptions {
  readonly name: string;
  /** Default: `"asset"`. */
  readonly group?: string;
}

/** The asset a reference points at, by name or by URI. */
export type AssetRefKey = { readonly name: string } | { readonly uri: string };

/** A task can list any of these as an inlet or an outlet. */
export type AssetLike = Asset | AssetRef | AssetAlias;

/** What a Dag can schedule on: one asset-like object, or a condition of them. */
export type AssetExpression = AssetLike | AssetCondition;

const BRAND = "AssetExpression";
const MAX_LENGTH = 1500;
const RESERVED_NAMES: ReadonlySet<string> = new Set(["self", "context"]);

type ConditionKind = "asset_all" | "asset_any";
type AssetKind = ConditionKind | "asset" | "asset_alias" | "asset_ref";

interface AssetRecord {
  readonly kind: AssetKind;
  /** The fields `encode_asset_like` writes beside the kind, as the author gave them. */
  readonly fields: JsonObject;
  /** Python's `requires_batching`: an `and` of several objects, anywhere in the condition. */
  readonly requiresBatching: boolean;
}

/** An asset expression as a schedule sends it. */
export interface AssetForm {
  /** The expression as `encode_asset_like` writes it: flat, with the kind in `__type`. */
  readonly form: JsonObject;
  /** Whether the expression needs several events to be met, which rules out one run per event. */
  readonly requiresBatching: boolean;
}

// Keyed by the object, so a class from another copy of this package finds nothing.
const records = new WeakMap<object, AssetRecord>();

// What each AssetWatcher sends: its name and the form of its trigger.
const watcherForms = new WeakMap<object, JsonObject>();

/** Shared by every asset-like class and by conditions, which Python also writes with `&` and `|`. */
export abstract class BaseAsset {
  protected constructor(kind: AssetKind, fields: JsonObject, requiresBatching = false) {
    brand(this, BRAND);
    records.set(this, { kind, fields: deepFreezeJson(fields), requiresBatching });
  }

  /** A condition met when this and every one of `others` is. */
  and(this: AssetExpression, ...others: readonly AssetExpression[]): AssetCondition {
    return new AssetCondition("asset_all", [this, ...others]);
  }

  /** A condition met when this or any of `others` is. */
  or(this: AssetExpression, ...others: readonly AssetExpression[]): AssetCondition {
    return new AssetCondition("asset_any", [this, ...others]);
  }
}

/** A data asset that tasks produce and Dags schedule on. */
export class Asset extends BaseAsset {
  // Declared only, so that an asset, a reference, an alias and a condition are different types.
  declare private readonly kind: "asset";

  constructor(options: AssetOptions) {
    super("asset", buildAsset(options));
  }

  /** Point at an asset another Dag defines, by name or by URI. */
  static ref(key: AssetRefKey): AssetRef {
    return new AssetRef(key);
  }

  /** A condition met when every item is. */
  static all(...items: readonly AssetExpression[]): AssetCondition {
    return new AssetCondition("asset_all", items);
  }

  /** A condition met when any item is. */
  static any(...items: readonly AssetExpression[]): AssetCondition {
    return new AssetCondition("asset_any", items);
  }
}

/** A reference to an asset by name or by URI, made by {@link Asset.ref}. */
export class AssetRef extends BaseAsset {
  declare private readonly kind: "asset_ref";

  /** @internal Made by `Asset.ref()`. */
  constructor(key: AssetRefKey) {
    super("asset_ref", buildRef(key));
  }
}

/** A stand-in for assets that a task names when it runs. */
export class AssetAlias extends BaseAsset {
  declare private readonly kind: "asset_alias";

  constructor(options: AssetAliasOptions) {
    super("asset_alias", buildAlias(options));
  }
}

/**
 * A Python trigger that queues an asset event whenever it fires, so a Dag scheduled on the asset
 * runs without a task producing it. Pass it in the `watchers` of an asset.
 */
export class AssetWatcher {
  constructor(options: AssetWatcherOptions) {
    const { name, trigger } = checkOptions("AssetWatcher", options, ["name", "trigger"]);
    const { classpath, kwargs, queue } = readTriggerRef(trigger, "AssetWatcher trigger");
    brand(this, "AssetWatcher");
    watcherForms.set(
      this,
      deepFreezeJson({
        name: checkText("AssetWatcher", "name", name),
        trigger: {
          classpath,
          kwargs: kwargs as JsonObject,
          ...(queue !== undefined && { queue }),
        },
      }),
    );
  }
}

/** Several assets combined with `and` or `or`. A Dag can schedule on it; a task cannot list it. */
export class AssetCondition extends BaseAsset {
  declare private readonly kind: "condition";

  /** @internal Made by `Asset.all()`, `Asset.any()`, `and()` and `or()`. */
  constructor(kind: ConditionKind, items: readonly AssetExpression[]) {
    const parts = readItems(kind, items);
    super(
      kind,
      { objects: parts.map(flatForm) },
      (kind === "asset_all" && parts.length > 1) || parts.some((part) => part.requiresBatching),
    );
  }
}

/** Internal: whether `value` carries an asset brand, from any copy of this package. */
export function hasAssetBrand(value: unknown): boolean {
  return hasBrand(value, BRAND);
}

/** Internal: an asset expression as a schedule sends it. `label` names `value` in an error. */
export function readAssetExpression(value: unknown, label: string): AssetForm {
  const record = readRecord(value, label);
  return { form: flatForm(record), requiresBatching: record.requiresBatching };
}

function readRecord(value: unknown, label: string): AssetRecord {
  const record = typeof value === "object" && value !== null ? records.get(value) : undefined;
  if (record !== undefined) return record;
  if (hasAssetBrand(value)) throw new Error(`${label} ${DUPLICATE_COPY_HINT}`);
  throw new Error(
    `${label} must be an asset, an alias, a reference or a condition of them, not ${describeType(value)}`,
  );
}

function flatForm({ kind, fields }: AssetRecord): JsonObject {
  return { __type: kind, ...fields };
}

const TASK_ASSET_KEYS = ["inlets", "outlets"] as const;

/**
 * Internal: check the `inlets` and `outlets` of a task spec. A task lists assets, aliases and
 * references, not conditions. `owner` names the task in an error.
 */
export function checkTaskAssets(owner: string, spec: Readonly<Record<string, unknown>>): void {
  for (const key of TASK_ASSET_KEYS) {
    if (spec[key] !== undefined) encodeTaskAssets(spec[key], `${key} of ${owner}`);
  }
}

/**
 * Internal: a task's `inlets` or `outlets` as the serialized Dag holds them: each item wrapped as
 * `{__type, __var}`, as Python's serializer wraps an asset in a task field.
 */
export function encodeTaskAssets(value: unknown, label: string): JsonValue[] {
  if (!Array.isArray(value)) {
    throw new Error(`${label} must be an array of assets, aliases or references`);
  }
  return value.map((item: unknown, index) => {
    const { kind, fields } = readRecord(item, `Item ${index} of ${label}`);
    if (kind === "asset_all" || kind === "asset_any") {
      throw new Error(
        `Item ${index} of ${label} is a condition; a task lists assets, aliases and references, ` +
          "and only a Dag schedules on a condition",
      );
    }
    return { __type: kind, __var: fields };
  });
}

function readItems(kind: ConditionKind, items: readonly AssetExpression[]): AssetRecord[] {
  const name = kind === "asset_all" ? "Asset.all()" : "Asset.any()";
  if (items.length === 0) throw new Error(`${name} needs at least one asset`);
  return items.map((item, index) => readRecord(item, `Item ${index} of ${name}`));
}

function buildAsset(options: AssetOptions): JsonObject {
  const owner = "Asset";
  const known = ["name", "uri", "group", "extra", "watchers", "accessControl"];
  const { name, uri, group, extra, watchers, accessControl } = checkOptions(owner, options, known);
  if (name === undefined && uri === undefined) {
    throw new Error("Asset requires either a name or a uri");
  }
  if (name !== undefined) {
    checkText(owner, "name", name);
    if (RESERVED_NAMES.has(name as string))
      throw new Error(`prohibited name for asset: ${name as string}`);
  }
  if (uri !== undefined && hasAirflowScheme(checkText(owner, "uri", uri))) {
    throw new Error("Asset scheme 'airflow' is reserved");
  }
  const control = buildAccessControl(accessControl);
  const watcherList = watchers === undefined ? [] : readWatchers(watchers);
  return {
    ...(name !== undefined && { name: name as string }),
    ...(uri !== undefined && { uri: uri as string }),
    group: group === undefined ? "asset" : checkText(owner, "group", group, true),
    extra: extra === undefined ? {} : buildExtra(extra),
    ...(watcherList.length > 0 && { watchers: watcherList }),
    ...(control !== undefined && { access_control: control }),
  };
}

// Python's `urlsplit` skips leading whitespace and control characters before the scheme.
function hasAirflowScheme(uri: string): boolean {
  return /^airflow:/i.test(uri.replace(/^[\s\p{Cc}]+/u, ""));
}

function buildRef(key: AssetRefKey): JsonObject {
  const { name, uri } = checkOptions("Asset reference", key, ["name", "uri"]);
  if ((name === undefined) === (uri === undefined)) {
    throw new Error("Asset.ref() takes either a name or a uri, not both");
  }
  return name === undefined
    ? { uri: checkText("Asset reference", "uri", uri) }
    : { name: checkText("Asset reference", "name", name) };
}

function buildAlias(options: AssetAliasOptions): JsonObject {
  const { name, group } = checkOptions("AssetAlias", options, ["name", "group"]);
  return {
    name: checkText("AssetAlias", "name", name),
    group: group === undefined ? "asset" : checkText("AssetAlias", "group", group, true),
  };
}

function readWatchers(watchers: unknown): JsonObject[] {
  if (!Array.isArray(watchers)) {
    throw new Error(
      `Asset watchers must be an array of AssetWatcher objects, not ${describeType(watchers)}`,
    );
  }
  return watchers.map((watcher: unknown, index) => {
    const form =
      typeof watcher === "object" && watcher !== null ? watcherForms.get(watcher) : undefined;
    if (form !== undefined) return form;
    const label = `Item ${index} of the watchers of an Asset`;
    if (hasBrand(watcher, "AssetWatcher")) throw new Error(`${label} ${DUPLICATE_COPY_HINT}`);
    throw new Error(`${label} must be an AssetWatcher, not ${describeType(watcher)}`);
  });
}

// A team list or the allow-global flag, written only when it differs from Python's default.
function buildAccessControl(control: unknown): JsonObject | undefined {
  if (control === undefined) return undefined;
  const { producerTeams, consumerTeams, allowGlobal } = checkOptions(
    "Asset access control",
    control,
    ["producerTeams", "consumerTeams", "allowGlobal"],
  );
  const producers = producerTeams === undefined ? [] : readTeams("producerTeams", producerTeams);
  const consumers =
    consumerTeams === undefined ? undefined : readTeams("consumerTeams", consumerTeams);
  if (allowGlobal !== undefined && typeof allowGlobal !== "boolean") {
    throw new Error("Asset accessControl allowGlobal must be true or false");
  }
  const global = allowGlobal ?? true;
  if (producers.length === 0 && consumers === undefined && global) return undefined;
  return {
    producer_teams: producers,
    allow_global: global,
    ...(consumers !== undefined && { consumer_teams: consumers }),
  };
}

function readTeams(name: string, teams: unknown): string[] {
  if (
    !Array.isArray(teams) ||
    teams.some((team) => typeof team !== "string" || team.trim() === "")
  ) {
    throw new Error(`Asset accessControl ${name} must be an array of non-empty strings`);
  }
  return [...(teams as string[])];
}

function buildExtra(extra: unknown): JsonObject {
  if (!isPlainRecord(extra)) {
    throw new Error(`Asset extra must be an object, not ${describeType(extra)}`);
  }
  return toPlainJson(extra, "Asset extra") as JsonObject;
}

/**
 * Internal: an options object, rejected unless it is a plain object with only the `known` keys.
 * `owner` names the function or class that takes it in an error.
 */
export function checkOptions(
  owner: string,
  options: unknown,
  known: readonly string[],
): Readonly<Record<string, unknown>> {
  if (!isPlainRecord(options)) {
    throw new Error(`${owner} takes an object, not ${describeType(options)}`);
  }
  for (const key of Reflect.ownKeys(options)) {
    if (typeof key !== "string" || !known.includes(key)) {
      throw new Error(`Unknown option "${String(key)}" for ${owner}`);
    }
  }
  return options;
}

// The checks of Python's `_validate_identifier`. Python counts code points, not UTF-16 units.
function checkText(owner: string, attribute: string, value: unknown, allowEmpty = false): string {
  if (typeof value !== "string") {
    throw new Error(`${owner} ${attribute} must be a string, not ${describeType(value)}`);
  }
  if ([...value].length > MAX_LENGTH) {
    throw new Error(`${owner} ${attribute} cannot exceed ${MAX_LENGTH} characters`);
  }
  if (value !== "" && value.trim() === "") {
    throw new Error(`${owner} ${attribute} cannot be just whitespace`);
  }
  if (value === "" && !allowEmpty) throw new Error(`${owner} ${attribute} cannot be empty`);
  return value;
}
