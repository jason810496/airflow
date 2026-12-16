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

// The assets of the task that is running: what Airflow says it declares, the lookups that need the
// supervisor, and the events it emits. The run context carries the task's inlets, outlets and the
// assets its Dag is scheduled on, with their URIs already normalized. A runtime cannot normalize a
// URI itself, so a URI it builds, such as the destination of an alias event, goes to the supervisor.
//
//     prepare():  normalize the declared URIs (only when the run context has none), look up the
//                 asset of each reference, then ask Airflow whether an asset is inactive
//     handler:    outletEvents() records events on the accessors, inletEvents() asks for the events
//                 of an inlet, triggeringAssetEvents() reads the events that caused the Dag run, and
//                 assetStateStore() names the asset a state call is for
//     report():   task_outlets and outlet_events of the SucceedTask

import { readWireTimestamp, type CoordinatorClient } from "./client.js";
import type { AssetEventDagRunReference, AssetProfile, StartupDetails } from "./protocol.js";
import { readAssetExpression, type Asset, type AssetLike, type AssetRef } from "../sdk/assets.js";
import type { JsonObject, JsonValue, TriggeringAssetEvent } from "../sdk/client-types.js";
import type { InletTarget } from "../sdk/inlet-events.js";
import {
  OutletEventRecorder,
  type OutletEventAccessor,
  type OutletTarget,
  type ResolvedAsset,
} from "../sdk/outlet-events.js";
import { Timetable, timetableParseForm } from "../sdk/timetable.js";

/** What the runtime asks the supervisor for, apart from the events it sends with the success. */
export type AssetRequests = Pick<
  CoordinatorClient,
  "normalizeAssetUris" | "getAssetByName" | "getAssetByUri" | "validateInletsAndOutlets"
>;

/** How an asset state call addresses an asset: by name, or by URI for a reference by URI. */
export type AssetStateTarget =
  { readonly kind: "name"; readonly name: string } | { readonly kind: "uri"; readonly uri: string };

/** An asset of a task as `AssetProfile` lists it: a concrete asset, a reference or an alias. */
type Profile =
  | { readonly type: "Asset"; readonly name: string; readonly uri: string }
  | { readonly type: "AssetNameRef"; readonly name: string }
  | { readonly type: "AssetUriRef"; readonly uri: string }
  | { readonly type: "AssetAlias"; readonly name: string };

type RefProfile = Extract<Profile, { type: "AssetNameRef" | "AssetUriRef" }>;
type ConcreteProfile = Extract<Profile, { type: "Asset" }>;

/**
 * What a task of a Dag definition declares, for a run whose context has no `task_assets`, which is
 * a run on an API server older than the SDK. A stub TaskHandler has no Dag here, so it declares none.
 */
export interface DeclaredAssets {
  readonly inlets: readonly AssetLike[];
  readonly outlets: readonly AssetLike[];
  /** The `schedule` of the Dag: a string or a `Timetable`. */
  readonly schedule: unknown;
}

/** An asset in the inlets or outlets of the task is inactive, which fails it without a retry. */
export class InactiveAssetsError extends Error {
  constructor(inactive: readonly AssetProfile[]) {
    super(
      `Task has the following inactive assets in its inlets or outlets: ${inactive.map(renderInactive).join(", ")}`,
    );
    this.name = "InactiveAssetsError";
  }
}

function renderInactive({ name, uri }: AssetProfile): string {
  if (name && uri) return `Asset(name='${name}', uri='${uri}')`;
  return name ? `Asset.ref(name='${name}')` : `Asset.ref(uri='${uri ?? ""}')`;
}

/** The assets of a task from its run context, or from what its Dag declares when it has none. */
export function createTaskAssets(
  details: StartupDetails,
  declared?: DeclaredAssets,
): TaskAssetsState {
  const wire = details.ti_context.task_assets;
  const consumed = details.ti_context.dag_run?.consumed_asset_events ?? [];
  if (wire != null) {
    return new TaskAssetsState({
      inlets: (wire.inlets ?? []).map(profileOfWire),
      outlets: (wire.outlets ?? []).map(profileOfWire),
      scheduled: (wire.schedule_assets ?? []).map(profileOfWire),
      normalized: true,
      consumed,
    });
  }
  return new TaskAssetsState({
    inlets: (declared?.inlets ?? []).map((like) => readLike(like, "An inlet").profile),
    outlets: (declared?.outlets ?? []).map((like) => readLike(like, "An outlet").profile),
    scheduled: scheduledAssets(declared?.schedule),
    normalized: false,
    consumed,
  });
}

interface TaskAssetsInit {
  readonly inlets: readonly Profile[];
  readonly outlets: readonly Profile[];
  readonly scheduled: readonly Profile[];
  /** Whether every URI is already in the form Airflow stores. */
  readonly normalized: boolean;
  /** The asset events that caused the Dag run, as the run context lists them. */
  readonly consumed: readonly AssetEventDagRunReference[];
}

export class TaskAssetsState {
  #inlets: readonly Profile[];
  #outlets: readonly Profile[];
  #scheduled: readonly Profile[];
  #normalized: boolean;
  readonly #consumed: readonly AssetEventDagRunReference[];
  #triggering: readonly TriggeringAssetEvent[] | undefined;
  #requests: AssetRequests | undefined;
  // Keyed `name:<name>` and `uri:<uri>`; null for a reference that points at no asset.
  readonly #lookups = new Map<string, ResolvedAsset | null>();
  readonly #normalizedUris = new Map<string, string>();
  readonly #recorders = new Map<string, OutletEventRecorder>();

  constructor(init: TaskAssetsInit) {
    this.#inlets = init.inlets;
    this.#outlets = init.outlets;
    this.#scheduled = init.scheduled;
    this.#normalized = init.normalized;
    this.#consumed = init.consumed;
  }

  /** Give the state what it asks the supervisor with. It exists once the client does. */
  connect(requests: AssetRequests): void {
    this.#requests = requests;
  }

  /**
   * Get the task ready to run: normalize what the run context did not, look up the asset of each
   * reference, and fail when Airflow reports an inactive asset. A reference among the inlets that
   * points at nothing fails the task. One among the outlets only fails when the task uses it.
   */
  async prepare(): Promise<void> {
    await this.#normalizeDeclared();
    for (const inlet of this.#inlets) {
      if (isRef(inlet) && (await this.#lookUp(inlet)) === null) {
        throw new Error(`${label(inlet)} points at no asset`);
      }
    }
    for (const outlet of this.#outlets) {
      if (isRef(outlet)) await this.#lookUp(outlet);
    }
    if (this.#inlets.length + this.#outlets.length === 0) return;
    const inactive = await this.#connected().validateInletsAndOutlets();
    if (inactive.length > 0) throw new InactiveAssetsError(inactive);
  }

  /** The accessor for an outlet of the task. Throws for an asset that is not one. */
  outletEvents(asset: AssetLike): OutletEventAccessor {
    const target = this.#outletTarget(readLike(asset, "The argument of outletEvents()").profile);
    const key =
      target.kind === "alias" ? `alias:${target.name}` : JSON.stringify([target.name, target.uri]);
    let recorder = this.#recorders.get(key);
    if (recorder === undefined) {
      recorder = new OutletEventRecorder(target, (destination) =>
        this.#resolveDestination(destination),
      );
      this.#recorders.set(key, recorder);
    }
    return recorder;
  }

  /**
   * What an `inletEvents()` call for `asset` reads events of. A reference is matched with the
   * assets of the inlets, which `prepare()` has looked up, so it needs no request. Throws for an
   * asset that is not an inlet of the task.
   */
  inletTarget(asset: AssetLike): InletTarget {
    const wanted = readLike(asset, "The argument of inletEvents()").profile;
    if (wanted.type === "AssetAlias") {
      if (this.#inlets.some((inlet) => inlet.type === "AssetAlias" && inlet.name === wanted.name)) {
        return { kind: "alias", name: wanted.name };
      }
    } else {
      const inlet = this.#assetsOf(this.#inlets).find((found) => matches(wanted, found));
      if (inlet !== undefined) return { kind: "asset", name: inlet.name, uri: inlet.uri };
    }
    throw new Error(`${label(wanted)} is not an inlet of this task`);
  }

  /**
   * What an `assetStateStore()` call for `asset` addresses the asset by, as Python's
   * `asset_state_store` does: an asset or a reference by name by its name, a reference by URI by
   * the URI it was declared with. Throws for an alias, and for an asset that is neither an inlet
   * nor an outlet of the task.
   */
  stateStoreTarget(asset: AssetLike): AssetStateTarget {
    const wanted = readLike(asset, "The argument of assetStateStore()").profile;
    if (wanted.type === "AssetAlias") {
      throw new TypeError("assetStateStore() takes an asset or an asset reference, not an alias");
    }
    const declared = [...this.#inlets, ...this.#outlets];
    if (wanted.type === "AssetUriRef") {
      if (
        declared.some((profile) => profile.type === "AssetUriRef" && profile.uri === wanted.uri)
      ) {
        return { kind: "uri", uri: wanted.uri };
      }
    } else if (
      declared.some(
        (profile) =>
          (profile.type === "Asset" || profile.type === "AssetNameRef") &&
          profile.name === wanted.name,
      )
    ) {
      return { kind: "name", name: wanted.name };
    }
    throw new Error(`${label(wanted)} is neither an inlet nor an outlet of this task`);
  }

  /**
   * The events that caused the Dag run, for `asset`: those of the asset itself, or those that came
   * through the alias. A reference is matched with the asset of each event, which is the asset a
   * lookup would find, so it needs no request. Throws for a declared reference that points at no
   * asset, and answers `[]` for any other asset with no events.
   */
  triggeringAssetEvents(asset: AssetLike): readonly TriggeringAssetEvent[] {
    const wanted = readLike(asset, "The argument of triggeringAssetEvents()").profile;
    const events = (this.#triggering ??= this.#consumed.map(readConsumedEvent));
    switch (wanted.type) {
      case "AssetAlias":
        return events.filter((event) => event.sourceAliases.includes(wanted.name));
      case "Asset": {
        const { name, uri } = this.#knownAsset(wanted.name) ?? {
          name: wanted.name,
          uri: this.#normalizedUris.get(wanted.uri) ?? wanted.uri,
        };
        return events.filter((event) => event.asset.name === name && event.asset.uri === uri);
      }
      default:
        if (this.#lookups.get(refKey(wanted)) === null) {
          throw new Error(`${label(wanted)} points at no asset`);
        }
        return events.filter((event) => matches(wanted, event.asset));
    }
  }

  /** The inlets and outlets the task declares, as `TaskStarted` lists them. */
  declared(): { inlets: AssetProfile[]; outlets: AssetProfile[] } {
    return { inlets: this.#inlets.map(toWire), outlets: this.#outlets.map(toWire) };
  }

  /** `task_outlets` and `outlet_events` of the `SucceedTask`, as Python's task runner builds them. */
  report(): { task_outlets: AssetProfile[]; outlet_events: Record<string, unknown>[] } {
    const events: Record<string, unknown>[] = [];
    for (const recorder of this.#recorders.values()) {
      const { target } = recorder;
      if (target.kind === "asset") {
        const key = { name: target.name, uri: target.uri };
        const partitions = recorder.partitionKeys;
        if (partitions.length === 0) {
          events.push({ dest_asset_key: key, extra: recorder.extra });
        }
        for (const partitionKey of partitions) {
          events.push({ dest_asset_key: key, extra: recorder.extra, partition_key: partitionKey });
        }
      }
      for (const { destination, extra } of recorder.aliasEvents) {
        events.push({
          source_alias_name: target.name,
          dest_asset_key: { name: destination.name, uri: destination.uri },
          dest_asset_extra: destination.extra,
          extra,
        });
      }
    }
    return { task_outlets: this.#outlets.map(toWire), outlet_events: events };
  }

  #connected(): AssetRequests {
    if (this.#requests === undefined) {
      throw new Error("The assets of this task cannot reach Airflow: no client is connected");
    }
    return this.#requests;
  }

  async #normalizeDeclared(): Promise<void> {
    if (this.#normalized) return;
    const raw = new Set<string>();
    for (const profile of [...this.#inlets, ...this.#outlets, ...this.#scheduled]) {
      if (profile.type === "Asset") raw.add(profile.uri);
    }
    this.#normalized = true;
    if (raw.size === 0) return;
    const normalized = await this.#connected().normalizeAssetUris([...raw]);
    const swap = (profile: Profile): Profile =>
      profile.type === "Asset"
        ? { ...profile, uri: this.#remember(normalized, profile.uri) }
        : profile;
    this.#inlets = this.#inlets.map(swap);
    this.#outlets = this.#outlets.map(swap);
    this.#scheduled = this.#scheduled.map(swap);
  }

  #remember(normalized: Readonly<Record<string, string>>, uri: string): string {
    if (!Object.hasOwn(normalized, uri)) {
      throw new Error(`The supervisor did not normalize the asset URI ${JSON.stringify(uri)}`);
    }
    const result = normalized[uri]!;
    this.#normalizedUris.set(uri, result);
    return result;
  }

  async #lookUp(ref: RefProfile): Promise<ResolvedAsset | null> {
    const key = ref.type === "AssetNameRef" ? `name:${ref.name}` : `uri:${ref.uri}`;
    const cached = this.#lookups.get(key);
    if (cached !== undefined) return cached;
    const requests = this.#connected();
    const wire =
      ref.type === "AssetNameRef"
        ? await requests.getAssetByName(ref.name)
        : await requests.getAssetByUri(ref.uri);
    if (wire === null) {
      this.#lookups.set(key, null);
      return null;
    }
    const found: ResolvedAsset = {
      name: wire.name,
      uri: wire.uri,
      extra: (wire.extra ?? {}) as JsonObject,
    };
    this.#lookups.set(`name:${found.name}`, found);
    this.#lookups.set(`uri:${found.uri}`, found);
    return found;
  }

  /** The concrete assets among `lets`, with each reference as the asset it points at. */
  #assetsOf(lets: readonly Profile[]): ResolvedAsset[] {
    const assets: ResolvedAsset[] = [];
    for (const profile of lets) {
      if (profile.type === "Asset")
        assets.push({ name: profile.name, uri: profile.uri, extra: {} });
      else if (isRef(profile)) {
        const found = this.#lookups.get(refKey(profile));
        if (found) assets.push(found);
      }
    }
    return assets;
  }

  #outletTarget(wanted: Profile): OutletTarget {
    if (wanted.type === "AssetAlias") {
      if (
        this.#outlets.some((outlet) => outlet.type === "AssetAlias" && outlet.name === wanted.name)
      ) {
        return { kind: "alias", name: wanted.name };
      }
      throw new Error(`${label(wanted)} is not an outlet of this task`);
    }
    const outlet = this.#assetsOf(this.#outlets).find((asset) => matches(wanted, asset));
    if (outlet !== undefined) return { kind: "asset", name: outlet.name, uri: outlet.uri };
    const key = isRef(wanted) ? refKey(wanted) : undefined;
    if (key !== undefined && this.#lookups.get(key) === null) {
      throw new Error(`${label(wanted)} points at no asset`);
    }
    throw new Error(`${label(wanted)} is not an outlet of this task`);
  }

  /** The asset an alias event is for. A URI the run context does not hold is normalized once. */
  async #resolveDestination(destination: Asset | AssetRef): Promise<ResolvedAsset> {
    const { profile, extra } = readLike(destination, "The asset of add()");
    if (profile.type === "AssetAlias") {
      throw new TypeError("add() takes an asset or an asset reference, not an alias");
    }
    if (profile.type !== "Asset") {
      const found = await this.#lookUp(profile);
      if (found === null) throw new Error(`${label(profile)} points at no asset`);
      return found;
    }
    const known = this.#knownAsset(profile.name);
    return {
      name: profile.name,
      uri: known?.uri ?? (await this.#normalizeUri(profile.uri)),
      extra,
    };
  }

  #knownAsset(name: string): ConcreteProfile | ResolvedAsset | undefined {
    const listed = [...this.#outlets, ...this.#inlets, ...this.#scheduled].find(
      (profile): profile is ConcreteProfile => profile.type === "Asset" && profile.name === name,
    );
    return listed ?? this.#lookups.get(`name:${name}`) ?? undefined;
  }

  async #normalizeUri(raw: string): Promise<string> {
    const cached = this.#normalizedUris.get(raw);
    if (cached !== undefined) return cached;
    return this.#remember(await this.#connected().normalizeAssetUris([raw]), raw);
  }
}

/** Whether `asset` is the one `wanted` names: by its URI for a URI reference, by its name otherwise. */
function matches(
  wanted: ConcreteProfile | RefProfile,
  asset: { readonly name: string; readonly uri: string },
): boolean {
  return wanted.type === "AssetUriRef" ? asset.uri === wanted.uri : asset.name === wanted.name;
}

/** An event of `consumed_asset_events` as the task reads it. */
function readConsumedEvent(wire: AssetEventDagRunReference): TriggeringAssetEvent {
  return Object.freeze({
    timestamp: readWireTimestamp(wire.timestamp, "the timestamp of a triggering asset event"),
    extra: wire.extra as JsonObject,
    asset: Object.freeze({
      name: wire.asset.name,
      uri: wire.asset.uri,
      extra: wire.asset.extra as JsonObject,
    }),
    sourceDagId: wire.source_dag_id ?? null,
    sourceTaskId: wire.source_task_id ?? null,
    sourceRunId: wire.source_run_id ?? null,
    sourceMapIndex: wire.source_map_index ?? null,
    sourceAliases: Object.freeze(wire.source_aliases.map((alias) => alias.name)),
    partitionKey: wire.partition_key ?? null,
  });
}

function isRef(profile: Profile): profile is RefProfile {
  return profile.type === "AssetNameRef" || profile.type === "AssetUriRef";
}

function refKey(ref: RefProfile): string {
  return ref.type === "AssetNameRef" ? `name:${ref.name}` : `uri:${ref.uri}`;
}

function label(profile: Profile): string {
  switch (profile.type) {
    case "Asset":
      return `The asset "${profile.name}"`;
    case "AssetNameRef":
      return `The reference to the asset named "${profile.name}"`;
    case "AssetUriRef":
      return `The reference to the asset with the URI "${profile.uri}"`;
    case "AssetAlias":
      return `The alias "${profile.name}"`;
  }
}

function toWire(profile: Profile): AssetProfile {
  switch (profile.type) {
    case "Asset":
      return { name: profile.name, uri: profile.uri, type: profile.type };
    case "AssetNameRef":
    case "AssetAlias":
      return { name: profile.name, type: profile.type };
    case "AssetUriRef":
      return { uri: profile.uri, type: profile.type };
  }
}

function profileOfWire(wire: AssetProfile): Profile {
  const { name, uri, type } = wire;
  if (type === "Asset" && name && uri) return { type, name, uri };
  if ((type === "AssetNameRef" || type === "AssetAlias") && name) return { type, name };
  if (type === "AssetUriRef" && uri) return { type, uri };
  throw new Error(`Airflow sent the task an asset it cannot read: ${JSON.stringify(wire)}`);
}

/** An asset the author holds, as a profile with the raw URI, and its `extra`. */
function readLike(like: unknown, what: string): { profile: Profile; extra: JsonObject } {
  const { form } = readAssetExpression(like, what);
  switch (form["__type"]) {
    case "asset": {
      const name = (form["name"] ?? form["uri"]) as string;
      const uri = (form["uri"] ?? form["name"]) as string;
      return { profile: { type: "Asset", name, uri }, extra: (form["extra"] ?? {}) as JsonObject };
    }
    case "asset_ref":
      return {
        profile:
          form["name"] === undefined
            ? { type: "AssetUriRef", uri: form["uri"] as string }
            : { type: "AssetNameRef", name: form["name"] as string },
        extra: {},
      };
    case "asset_alias":
      return { profile: { type: "AssetAlias", name: form["name"] as string }, extra: {} };
    default:
      throw new Error(`${what} must be an asset, an alias or a reference, not a condition`);
  }
}

/** The concrete assets in the schedule of a Dag, whose parse form holds each as `{__type: "asset"}`. */
function scheduledAssets(schedule: unknown): Profile[] {
  const found: Profile[] = [];
  const walk = (value: unknown): void => {
    if (Array.isArray(value)) value.forEach(walk);
    else if (typeof value === "object" && value !== null) {
      const record = value as Record<string, JsonValue | undefined>;
      if (record["__type"] === "asset") {
        const name = (record["name"] ?? record["uri"]) as string;
        found.push({ type: "Asset", name, uri: (record["uri"] ?? record["name"]) as string });
      } else {
        Object.values(record).forEach(walk);
      }
    }
  };
  if (schedule instanceof Timetable) walk(timetableParseForm(schedule));
  return found;
}
