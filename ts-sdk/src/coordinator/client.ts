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

import type { CommChannel } from "./comm-channel.js";
import type { LogChannel } from "./log-channel.js";
import type { TaskContext } from "../sdk/task.js";
import type { AssetStateStore, TaskClient, TaskStateStore } from "../sdk/client.js";
import type { Asset, AssetLike, AssetRef } from "../sdk/assets.js";
import type { AssetStateTarget } from "./assets.js";
import type {
  AssetEvent,
  ConnectionResult,
  GetXComOpts,
  InletEventAccessor,
  JsonCompatible,
  JsonObject,
  JsonValue,
  PreviousSuccessfulDagRun,
  SetXComOpts,
  TaskStateStoreSetOpts,
} from "../sdk/client-types.js";
import { NEVER_EXPIRE } from "../sdk/client-types.js";
import { ConnectionNotFoundError, VariableNotFoundError } from "../sdk/client.js";
import { decodeEnvelopes } from "../sdk/envelope.js";
import {
  InletEventsAccessor,
  type InletEventRequest,
  type InletTarget,
} from "../sdk/inlet-events.js";
import { errorMessage } from "../sdk/error-message.js";
import { validateDecision, type RetryDecision } from "../sdk/retry.js";
import type { PythonRetryPolicyForm } from "../sdk/retry-policy-ref.js";
import type { ErrorDescription } from "./retry-eval.js";
import { holdsXComSequence, materializeXComSequences } from "./xcom-sequence.js";
import type {
  GetVariable,
  PutVariable,
  DeleteVariable,
  GetXCom,
  GetXComCount,
  GetXComSequenceItem,
  GetXComSequenceSlice,
  SetXCom,
  RenderTemplateFields,
  ResolveArgBindings,
  ArgBindingsResult,
  ArgBindingsFailed,
  GetConnection,
  SkipDownstreamTasks,
  TriggerDagRun,
  GetDagRunState,
  GetDag,
  GetPrevSuccessfulDagRun,
  GetTaskRescheduleStartDate,
  EvaluateRetryPolicy,
  RetryDecisionResult,
  PrevSuccessfulDagRunResult,
  UpdateDagRunNote,
  SetRenderedMapIndex,
  ClearTaskStateStore,
  DeleteTaskStateStore,
  GetTaskStateStore,
  SetTaskStateStore,
  ConnectionResult as WireConnectionResult,
  CreateHITLDetailPayload,
  AssetEventResponse,
  AssetEventsResult,
  AssetProfile,
  AssetResult,
  GetAssetByName,
  GetAssetByUri,
  GetAssetEventByAsset,
  GetAssetEventByAssetAlias,
  NormalizeAssetUris,
  ValidateInletsAndOutlets,
} from "./protocol.js";

/**
 * What a supervisor "row is absent" error means for an operation.
 *
 * `"throw"` always throws (a swallowed error on a `void` call would read as
 * success); otherwise, the `ErrorType` codes that mean "absent" plus whether
 * a wrapped API server 404 also counts (see `isAbsent`).
 */
type AbsentRowPolicy = "throw" | { codes: readonly string[]; apiServer404: boolean };

/** The key a task's return value is stored under, as Python `@task` does. */
export const XCOM_RETURN_KEY = "return_value";

type XComTargetOpts = Pick<SetXComOpts, "key" | "dagId" | "runId" | "taskId" | "mapIndex">;

/**
 * The task instance a client acts for. A task's own {@link TaskContext} is one. A callback outside a
 * task's own run names its Dag run and has no task, so it passes an empty `taskId` and reads XComs
 * of the tasks it names.
 */
export interface ClientTarget {
  readonly ti: Pick<TaskContext["ti"], "dagId" | "runId" | "taskId" | "mapIndex" | "tryNumber">;
}

function resolveXComTarget(opts: XComTargetOpts, ctx: ClientTarget) {
  // The supervisor never replies to a frame with a wrongly typed field, so the
  // task would hang instead of failing fast.
  const key = opts.key ?? XCOM_RETURN_KEY;
  assertKey(key, "XCom key");
  for (const [label, id] of [
    ["dagId", opts.dagId],
    ["taskId", opts.taskId],
    ["runId", opts.runId],
  ] as const) {
    if (id != null) assertKey(id, `XCom ${label}`);
  }
  assertMapIndex(opts.mapIndex);
  return {
    key,
    dag_id: opts.dagId ?? ctx.ti.dagId,
    task_id: opts.taskId ?? ctx.ti.taskId,
    run_id: opts.runId ?? ctx.ti.runId,
  };
}

function fromWireConnection(body: WireConnectionResult): ConnectionResult {
  return {
    id: body.conn_id,
    type: body.conn_type,
    host: body.host ?? null,
    schema: body.schema ?? null,
    login: body.login ?? null,
    password: body.password ?? null,
    port: body.port ?? null,
    extra: body.extra ?? null,
  };
}

/** The longest Dag run note the Execution API accepts, in characters. */
const DAG_RUN_NOTE_MAX_LENGTH = 1000;

function parseWireDate(value: string | null | undefined, field: string): Date | null {
  if (!value) return null;
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    throw new Error(`the previous successful Dag run has an unparsable ${field}: ${value}`);
  }
  return date;
}

/** A date-time on the wire is an ISO string, or a `Date` when the supervisor sends a msgpack timestamp. */
function fromWireDateTime(value: unknown, what: string): Date | null {
  if (value === null || value === undefined) return null;
  const date =
    value instanceof Date ? value : typeof value === "string" ? new Date(value) : undefined;
  if (date === undefined || Number.isNaN(date.getTime())) {
    throw new Error(`${what} is not a date-time: ${JSON.stringify(value)}`);
  }
  return date;
}

/** Internal: a date-time the wire always carries, as `fromWireDateTime` reads it, which throws on a null. */
export function readWireTimestamp(value: unknown, what: string): Date {
  const date = fromWireDateTime(value, what);
  if (date === null) throw new Error(`${what} is missing`);
  return date;
}

function readAssetEvents(body: Record<string, unknown> | null): AssetEvent[] {
  return ((body as unknown as AssetEventsResult).asset_events ?? []).map(fromWireAssetEvent);
}

function fromWireAssetEvent(wire: AssetEventResponse): AssetEvent {
  return {
    id: wire.id,
    timestamp: readWireTimestamp(wire.timestamp, "the timestamp of an asset event"),
    extra: (wire.extra ?? null) as JsonObject | null,
    asset: {
      name: wire.asset.name,
      uri: wire.asset.uri,
      group: wire.asset.group,
      extra: (wire.asset.extra ?? null) as JsonObject | null,
    },
    sourceDagId: wire.source_dag_id ?? null,
    sourceTaskId: wire.source_task_id ?? null,
    sourceRunId: wire.source_run_id ?? null,
    sourceMapIndex: wire.source_map_index ?? null,
    partitionKey: wire.partition_key ?? null,
  };
}

/** A first run has no previous one, and the supervisor then leaves every field out. */
function fromWirePreviousDagRun(body: PrevSuccessfulDagRunResult): PreviousSuccessfulDagRun | null {
  const run: PreviousSuccessfulDagRun = {
    dataIntervalStart: parseWireDate(body.data_interval_start, "data_interval_start"),
    dataIntervalEnd: parseWireDate(body.data_interval_end, "data_interval_end"),
    startDate: parseWireDate(body.start_date, "start_date"),
    endDate: parseWireDate(body.end_date, "end_date"),
  };
  return Object.values(run).every((value) => value === null) ? null : run;
}

/** The outcome of an XCom pull, keeping an absent row distinct from a stored null. */
export interface XComEntry {
  readonly found: boolean;
  /**
   * `null` both for a stored null and for an absent row. A Python serde envelope of a class the SDK
   * knows, such as an `ObjectStoragePath`, is already the instance it stands for.
   */
  readonly value: JsonValue;
}

const XCOM_ABSENT: XComEntry = { found: false, value: null };

/** Internal: which XCom an internal read is of, beyond what {@link GetXComOpts} names. */
export interface RuntimeXComOpts extends GetXComOpts {
  /**
   * Read the iteration before the running task's own, of a task in the same loop. Only the
   * runtime reads it, for a loop's previous result, so it is not a public {@link GetXComOpts} field.
   */
  readonly previousIteration?: boolean;
}

/** Internal: which task's values a sequence read is of, in the running task's Dag run. */
export interface XComSequenceOpts {
  readonly key: string;
  readonly taskId: string;
  readonly previousIteration?: boolean;
}

/**
 * A task's {@link TaskClient} plus the reads only the runtime itself makes.
 * Handlers are typed against `TaskClient`, so nothing added here is public API.
 */
export interface CoordinatorClient extends TaskClient {
  /**
   * Pull an XCom, reporting whether the row exists.
   *
   * {@link TaskClient.getXCom} answers `null` for an absent row and a stored
   * null alike. Argument binding needs them apart: an upstream that pushed no
   * output fails the task, while one that pushed null binds null.
   */
  getXComEntry(opts: RuntimeXComOpts): Promise<XComEntry>;

  /** How many values a sequence read of `opts` covers. */
  getXComCount(opts: XComSequenceOpts): Promise<number>;
  /** The value at `offset` of a sequence read, negative counting from the end. */
  getXComSequenceItem(opts: XComSequenceOpts & { readonly offset: number }): Promise<XComEntry>;
  /** The values from `start` to `stop` of a sequence read, as Python slices them. */
  getXComSequenceSlice(
    opts: XComSequenceOpts & { readonly start?: number; readonly stop?: number },
  ): Promise<JsonValue[]>;

  /**
   * Have the supervisor's Python sidecar resolve this mapped instance's arguments from `dag`, the
   * serialized Dag the Dag processor reads. Answers what the sidecar sent: the bindings, or how to
   * end the task when it could not resolve them.
   */
  resolveArgBindings(
    dag: ResolveArgBindings["dag"],
  ): Promise<ArgBindingsResult | ArgBindingsFailed>;

  /**
   * Have the supervisor's Python sidecar render `values`, the literal template fields of the
   * running task, with the Jinja context of a Python task. Answers the rendered value of each
   * name, and throws the supervisor's message when a template fails to render. The rendered
   * fields show in the UI, and each request adds to those of the earlier ones.
   */
  renderTemplateFields(values: Record<string, JsonValue>): Promise<Record<string, JsonValue>>;

  /** Mark direct downstream tasks of the running task as skipped; none is a no-op. */
  skipDownstreamTasks(taskIds: readonly string[]): Promise<void>;

  /**
   * Trigger a Dag run. `"already_exists"` is the one refusal a trigger task
   * handles itself; any other error throws.
   */
  triggerDagRun(msg: Omit<TriggerDagRun, "type">): Promise<"triggered" | "already_exists">;
  /** The state of a Dag run, as `GetDagRunState` reports it. */
  getDagRunState(dagId: string, runId: string): Promise<string>;
  /** Whether a Dag is paused. */
  isDagPaused(dagId: string): Promise<boolean>;

  /**
   * When the task instance first asked to be rescheduled in try `tryNumber`, which defaults to the
   * current try, or `null` when it never has. Airflow also sends it with the task's run context, so
   * this is the read for a run that lacks it.
   */
  getTaskRescheduleStartDate(tryNumber?: number): Promise<Date | null>;

  /**
   * What the Python retry policy `ref` decides for a task that failed with `error`. Airflow answers
   * every request, one that outlives the policy's timeout included, so this waits as long as it
   * takes. A reply that is not a valid decision counts as `default`. Rejects with a
   * {@link RetryPolicyRequestError} when Airflow cannot answer.
   */
  evaluateRetryPolicy(ref: PythonRetryPolicyForm, error: ErrorDescription): Promise<RetryDecision>;

  /**
   * Write the Human-in-the-loop request of a task instance. Writing it again replaces the
   * request and drops any response already given, so a resumed task must never call this.
   */
  createHITLDetail(msg: Omit<CreateHITLDetailPayload, "type">): Promise<void>;

  /**
   * Have the supervisor's Python sidecar give each URI the form a Python `Asset` stores. Answers
   * the normalized URI by the URI as sent, and throws the supervisor's message for an invalid one.
   */
  normalizeAssetUris(uris: readonly string[]): Promise<Readonly<Record<string, string>>>;
  /** The asset with this name, or `null` when there is none. */
  getAssetByName(name: string): Promise<AssetResult | null>;
  /** The asset with this URI, or `null` when there is none. */
  getAssetByUri(uri: string): Promise<AssetResult | null>;
  /** The assets in the inlets and outlets of the running task that are no longer active. */
  validateInletsAndOutlets(): Promise<readonly AssetProfile[]>;
  /** The events of the asset with this name and URI that match `request`. */
  getAssetEventByAsset(
    asset: { readonly name: string; readonly uri: string },
    request: InletEventRequest,
  ): Promise<AssetEvent[]>;
  /** The events of the alias with this name that match `request`. */
  getAssetEventByAssetAlias(aliasName: string, request: InletEventRequest): Promise<AssetEvent[]>;
}

const VARIABLE_ABSENT_POLICY: AbsentRowPolicy = {
  codes: ["VARIABLE_NOT_FOUND"],
  apiServer404: true,
};
const XCOM_ABSENT_POLICY: AbsentRowPolicy = { codes: ["XCOM_NOT_FOUND"], apiServer404: true };
const CONNECTION_ABSENT_POLICY: AbsentRowPolicy = {
  codes: ["CONNECTION_NOT_FOUND"],
  apiServer404: true,
};
const TASK_STATE_STORE_ABSENT_POLICY: AbsentRowPolicy = {
  codes: ["TASK_STORE_NOT_FOUND"],
  apiServer404: false,
};
const ASSET_STATE_STORE_ABSENT_POLICY: AbsentRowPolicy = {
  codes: ["ASSET_STORE_NOT_FOUND"],
  apiServer404: false,
};
const ASSET_ABSENT_POLICY: AbsentRowPolicy = { codes: ["ASSET_NOT_FOUND"], apiServer404: true };

// The supervisor gives its sidecar 60 s to run a call, after up to 60 s for a new sidecar process to
// start, and answers a failure when that passes, so the runtime waits longer to hear it rather than
// give up first. An asset state call may run the `[workers] state_store_backend` in the sidecar.
const SIDECAR_CALL_TIMEOUT_MS = 150_000;

// A language SDK runtime cannot read Airflow config, so the coordinator passes
// `[state_store] default_retention_days` at launch
// (task-sdk/src/airflow/sdk/coordinators/_subprocess.py).
const RETENTION_DAYS_ENV_VAR = "AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS";
const MS_PER_SECOND = 1000;
const SECONDS_PER_DAY = 24 * 60 * 60;

function assertKey(key: string, label: string): void {
  if (typeof key !== "string") {
    throw new TypeError(`${label} must be a string, got ${typeof key}`);
  }
  if (key === "") {
    throw new RangeError(`${label} must not be empty`);
  }
}

function assertStateValue(value: unknown, label: string): void {
  if (
    value === null ||
    value === undefined ||
    (typeof value === "number" && !Number.isFinite(value))
  ) {
    throw new TypeError(`${label} value must not be null, NaN, or Infinity`);
  }
}

function assertMapIndex(mapIndex: number | null | undefined): void {
  if (mapIndex === undefined || mapIndex === null) return;
  if (typeof mapIndex !== "number") {
    throw new TypeError(`XCom mapIndex must be an integer or null, got ${typeof mapIndex}`);
  }
  if (!Number.isInteger(mapIndex)) {
    throw new RangeError(`XCom mapIndex must be an integer, got ${mapIndex}`);
  }
}

// Python's `datetime` (and the wire format it parses) cannot represent a year
// past 9999, and the supervisor silently drops a frame it cannot decode
// rather than replying with an error, so the task would hang instead of
// failing fast. Route both retention paths through this check.
function toExpiresAt(seconds: number): string {
  const at = new Date(Date.now() + seconds * MS_PER_SECOND);
  if (Number.isNaN(at.getTime()) || at.getUTCFullYear() > 9999) {
    throw new RangeError(
      `a retention that ends ${seconds}s from now overflows the wire timestamp; ` +
        "use NEVER_EXPIRE instead",
    );
  }
  return at.toISOString();
}

/** Resolve `retention` (or the deployment default) to a wire `expires_at`. */
function resolveExpiresAt(seconds: number | typeof NEVER_EXPIRE | undefined): string | null {
  if (seconds === undefined) {
    return resolveDefaultExpiresAt();
  }
  if (seconds === NEVER_EXPIRE) {
    return null;
  }
  if (!Number.isFinite(seconds) || seconds < 0) {
    throw new RangeError(`retention must be >= 0 or NEVER_EXPIRE, got ${String(seconds)}`);
  }
  return toExpiresAt(seconds);
}

// The coordinator always passes the setting, so an absent or malformed value is
// a misconfiguration and fails the write rather than silently retaining the key
// for a period nobody configured.
function resolveDefaultExpiresAt(): string | null {
  const raw = process.env[RETENTION_DAYS_ENV_VAR];
  if (raw === undefined) {
    throw new Error(
      `${RETENTION_DAYS_ENV_VAR} is not set, so the default retention is unknown. It carries ` +
        "[state_store] default_retention_days to the runtime; pass retention or " +
        "NEVER_EXPIRE to set the expiry explicitly.",
    );
  }
  const days = Number(raw);
  if (raw.trim() === "" || !Number.isInteger(days)) {
    throw new RangeError(`[state_store] default_retention_days must be a whole number, got ${raw}`);
  }
  if (days < 0) {
    throw new RangeError(
      `[state_store] default_retention_days must be >= 0, got ${raw}. Set to 0 to disable expiry.`,
    );
  }
  return days === 0 ? null : toExpiresAt(days * SECONDS_PER_DAY);
}

/** What Airflow told the runtime about the task a client acts for. */
export interface CoordinatorClientOptions {
  /**
   * Marks the XComs the task writes for itself as the Dag run's result. It comes from what Airflow
   * sent when it started the task, so it holds for a stub TaskHandler, which has no Dag of its own.
   */
  readonly returnsDagResult?: boolean;
  /**
   * Tells which asset or alias an `inletEvents()` or `assetStateStore()` call is for. Without it,
   * no asset is an inlet or an outlet.
   */
  readonly assets?: {
    inletTarget(asset: AssetLike): InletTarget;
    stateStoreTarget(asset: AssetLike): AssetStateTarget;
  };
}

/** Airflow could not say what a Python retry policy decides. */
export class RetryPolicyRequestError extends Error {
  override readonly name = "RetryPolicyRequestError";
}

// Airflow sends an absent field as null. A reply that breaks the rules of a decision, which Airflow
// checked too, counts as `default`.
function retryDecisionFromWire(body: Record<string, unknown>): RetryDecision {
  const { action, retry_delay_seconds, reason, max_reschedules, reschedule_timeout_seconds } =
    body as unknown as RetryDecisionResult;
  const decision = validateDecision({
    action,
    ...(retry_delay_seconds != null && { delay: retry_delay_seconds }),
    ...(reason != null && { reason }),
    ...(max_reschedules != null && { maxReschedules: max_reschedules }),
    ...(reschedule_timeout_seconds != null && { rescheduleTimeout: reschedule_timeout_seconds }),
  });
  return decision ?? Object.freeze({ action: "default", reason: "invalid decision" });
}

export function createCoordinatorClient(
  comm: CommChannel,
  ctx: ClientTarget,
  tiId: string,
  logs: LogChannel | null = null,
  { returnsDagResult = false, assets }: CoordinatorClientOptions = {},
): CoordinatorClient {
  async function rpc<T>(
    op: string,
    expectedType: string | null,
    request: unknown,
    extract: (body: Record<string, unknown> | null) => T,
    absent: AbsentRowPolicy,
    allowedError?: string,
    timeoutMs?: number,
  ): Promise<T | null> {
    logs?.debug(`${op} request`);
    const frame = await comm.request(request, timeoutMs === undefined ? {} : { timeoutMs });
    const err = parseFrameError(frame);
    if (err) {
      if (err.code === allowedError) {
        logs?.debug(`${op} answered ${err.code}`);
        return null;
      }
      if (absent !== "throw" && isAbsent(err, absent)) {
        logs?.debug(`${op} not found`, { error: err.code });
        return null;
      }
      logs?.warning(`${op} failed`, { error: err.code });
      throw new Error(`${op} failed: ${err.code}`);
    }
    const body = frame.body as Record<string, unknown> | null;
    if (expectedType !== null && body?.type !== expectedType) {
      logs?.error(`${op} unexpected response type`, {
        expected: expectedType,
        got: body?.type ?? null,
      });
      throw new Error(`${op}: unexpected response type ${JSON.stringify(body?.type)}`);
    }
    logs?.debug(`${op} ok`);
    return extract(body);
  }

  /** A request the supervisor answers through its Python sidecar. Its failure message is the sidecar's. */
  async function sidecarRequest<T>(
    op: string,
    expectedType: string,
    request: unknown,
    extract: (body: Record<string, unknown>) => T,
    timeoutMs: number | null = SIDECAR_CALL_TIMEOUT_MS,
  ): Promise<T> {
    logs?.debug(`${op} request`);
    const frame = await comm.request(request, { timeoutMs });
    const err = parseFrameError(frame);
    if (err) {
      logs?.warning(`${op} failed`, { error: err.code });
      throw new Error(err.message ?? `${op} failed: ${err.code}`);
    }
    const body = frame.body as Record<string, unknown> | null;
    if (body?.type !== expectedType) {
      throw new Error(`${op}: unexpected response type ${JSON.stringify(body?.type)}`);
    }
    return extract(body);
  }

  const taskStateStore: TaskStateStore = {
    async get<T = unknown>(key: string): Promise<T | null> {
      assertKey(key, "task state store key");
      const msg: GetTaskStateStore = { type: "GetTaskStateStore", ti_id: tiId, key };
      return rpc(
        "GetTaskStateStore",
        "TaskStateStoreResult",
        msg,
        (body) => body!.value as T,
        TASK_STATE_STORE_ABSENT_POLICY,
      );
    },

    async set<T>(
      key: string,
      value: NonNullable<JsonValue | JsonCompatible<T>>,
      opts: TaskStateStoreSetOpts = {},
    ): Promise<void> {
      assertKey(key, "task state store key");
      assertStateValue(value, "task state store");
      const msg: SetTaskStateStore = {
        type: "SetTaskStateStore",
        ti_id: tiId,
        key,
        value: value as JsonValue,
        expires_at: resolveExpiresAt(opts.retention),
      };
      await rpc("SetTaskStateStore", "OKResponse", msg, () => undefined, "throw");
    },

    async delete(key: string): Promise<void> {
      assertKey(key, "task state store key");
      const msg: DeleteTaskStateStore = { type: "DeleteTaskStateStore", ti_id: tiId, key };
      await rpc("DeleteTaskStateStore", "OKResponse", msg, () => undefined, "throw");
    },

    async clear(): Promise<void> {
      const msg: ClearTaskStateStore = { type: "ClearTaskStateStore", ti_id: tiId };
      await rpc("ClearTaskStateStore", "OKResponse", msg, () => undefined, "throw");
    },
  };

  function assetStateStore(asset: Asset | AssetRef): AssetStateStore {
    if (assets === undefined) {
      throw new Error(
        "No asset is an inlet or an outlet of this task: the client was given no task assets",
      );
    }
    const target = assets.stateStoreTarget(asset);
    const by = target.kind === "name" ? { name: target.name } : { uri: target.uri };
    const suffix = target.kind === "name" ? "ByName" : "ByUri";
    const call = <T>(
      verb: "Get" | "Set" | "Delete" | "Clear",
      fields: Record<string, unknown>,
      expectedType: string,
      extract: (body: Record<string, unknown> | null) => T,
      absent: AbsentRowPolicy,
    ) => {
      const type = `${verb}AssetStateStore${suffix}`;
      const msg = { type, ...by, ...fields };
      return rpc(type, expectedType, msg, extract, absent, undefined, SIDECAR_CALL_TIMEOUT_MS);
    };
    return {
      async get<T = unknown>(key: string): Promise<T | null> {
        assertKey(key, "asset state store key");
        return call(
          "Get",
          { key },
          "AssetStateStoreResult",
          (body) => body!.value as T,
          ASSET_STATE_STORE_ABSENT_POLICY,
        );
      },

      async set<T>(key: string, value: NonNullable<JsonValue | JsonCompatible<T>>): Promise<void> {
        assertKey(key, "asset state store key");
        assertStateValue(value, "asset state store");
        await call("Set", { key, value }, "OKResponse", () => undefined, "throw");
      },

      async delete(key: string): Promise<void> {
        assertKey(key, "asset state store key");
        await call("Delete", { key }, "OKResponse", () => undefined, "throw");
      },

      async clear(): Promise<void> {
        await call("Clear", {}, "OKResponse", () => undefined, "throw");
      },
    };
  }

  const client: CoordinatorClient = {
    // ---- Variables ----

    async getVariable(key: string): Promise<string | null> {
      const msg: GetVariable = { type: "GetVariable", key };
      return rpc(
        "GetVariable",
        "VariableResult",
        msg,
        (body) => body!.value as string,
        VARIABLE_ABSENT_POLICY,
      );
    },

    async getVariableOrThrow(key: string): Promise<string> {
      const value = await client.getVariable(key);
      if (value == null) throw new VariableNotFoundError(key);
      return value;
    },

    async setVariable(key: string, value: string, description?: string | null): Promise<void> {
      // The supervisor can't decode a non-string value and never replies.
      if (typeof value !== "string") {
        throw new TypeError(
          `variable value must be a string, got ${value === null ? "null" : typeof value}`,
        );
      }
      // `description` is a required wire field the supervisor validates, so it
      // is always sent; null is what Python's `Variable.set` stores by default.
      const msg: PutVariable = {
        type: "PutVariable",
        key,
        value,
        description: description ?? null,
      };
      await rpc("PutVariable", null, msg, () => undefined, "throw");
    },

    async deleteVariable(key: string): Promise<void> {
      const msg: DeleteVariable = { type: "DeleteVariable", key };
      await rpc("DeleteVariable", "OKResponse", msg, () => undefined, "throw");
    },

    // ---- XCom ----

    async getXComEntry(opts: RuntimeXComOpts): Promise<XComEntry> {
      assertKey(opts.taskId, "XCom taskId"); // Required: getXCom has no default task.
      const msg: GetXCom = {
        type: "GetXCom",
        ...resolveXComTarget(opts, ctx),
        // A null map index is resolved by the server by how the task is defined.
        map_index: opts.mapIndex ?? null,
        include_prior_dates: opts.includePriorDates ?? false,
        // Only set when asked for, so every other read stays what it was on the wire.
        ...(opts.previousIteration && { previous_iteration: true }),
      };
      const entry = await rpc<XComEntry>(
        "GetXCom",
        "XComResult",
        msg,
        (body) => ({
          found: true,
          // A row storing null arrives as an XComResult carrying null, so the
          // result frame decides `found` rather than the value.
          value: decodeEnvelopes((body!.value ?? null) as JsonValue) as JsonValue,
        }),
        XCOM_ABSENT_POLICY,
      );
      // `rpc` answers null for the supervisor's XCOM_NOT_FOUND.
      return entry ?? XCOM_ABSENT;
    },

    async getXComCount(opts: XComSequenceOpts): Promise<number> {
      const msg: GetXComCount = {
        type: "GetXComCount",
        key: opts.key,
        dag_id: ctx.ti.dagId,
        run_id: ctx.ti.runId,
        task_id: opts.taskId,
        previous_iteration: opts.previousIteration ?? false,
      };
      const count = await rpc(
        "GetXComCount",
        "XComCountResponse",
        msg,
        (body) => body!.len as number,
        "throw",
      );
      return count!;
    },

    async getXComSequenceItem(opts: XComSequenceOpts & { readonly offset: number }) {
      const msg: GetXComSequenceItem = {
        type: "GetXComSequenceItem",
        key: opts.key,
        dag_id: ctx.ti.dagId,
        run_id: ctx.ti.runId,
        task_id: opts.taskId,
        offset: opts.offset,
        previous_iteration: opts.previousIteration ?? false,
      };
      const entry = await rpc<XComEntry>(
        "GetXComSequenceItem",
        "XComSequenceIndexResult",
        msg,
        (body) => ({
          found: true,
          value: decodeEnvelopes((body!.root ?? null) as JsonValue) as JsonValue,
        }),
        XCOM_ABSENT_POLICY,
      );
      return entry ?? XCOM_ABSENT;
    },

    async getXComSequenceSlice(
      opts: XComSequenceOpts & { readonly start?: number; readonly stop?: number },
    ): Promise<JsonValue[]> {
      const msg: GetXComSequenceSlice = {
        type: "GetXComSequenceSlice",
        key: opts.key,
        dag_id: ctx.ti.dagId,
        run_id: ctx.ti.runId,
        task_id: opts.taskId,
        start: opts.start ?? null,
        stop: opts.stop ?? null,
        step: null,
        previous_iteration: opts.previousIteration ?? false,
      };
      const values = await rpc(
        "GetXComSequenceSlice",
        "XComSequenceSliceResult",
        msg,
        (body) => decodeEnvelopes((body!.root ?? []) as JsonValue) as JsonValue[],
        "throw",
      );
      return values!;
    },

    async resolveArgBindings(
      dag: ResolveArgBindings["dag"],
    ): Promise<ArgBindingsResult | ArgBindingsFailed> {
      const msg: ResolveArgBindings = { type: "ResolveArgBindings", dag };
      const reply = await rpc(
        "ResolveArgBindings",
        null,
        msg,
        (body) => {
          if (body?.type !== "ArgBindingsResult" && body?.type !== "ArgBindingsFailed") {
            throw new Error(
              `ResolveArgBindings: unexpected response type ${JSON.stringify(body?.type)}`,
            );
          }
          return body as unknown as ArgBindingsResult | ArgBindingsFailed;
        },
        "throw",
        undefined,
        SIDECAR_CALL_TIMEOUT_MS,
      );
      return reply!;
    },

    async renderTemplateFields(
      values: Record<string, JsonValue>,
    ): Promise<Record<string, JsonValue>> {
      const msg: RenderTemplateFields = { type: "RenderTemplateFields", values };
      return sidecarRequest(
        "RenderTemplateFields",
        "RenderedTemplateFieldsResult",
        msg,
        (body) => body.values as Record<string, JsonValue>,
      );
    },

    async getXCom<T = unknown>(opts: GetXComOpts): Promise<T | null> {
      const { value } = await client.getXComEntry(opts);
      return (value as unknown as T) ?? null;
    },

    async setXCom<T>(opts: SetXComOpts<T>): Promise<void> {
      const target = resolveXComTarget(opts, ctx);
      // A map index only names a row of the task that owns it, so another task or
      // run does not inherit it. `mapIndex` is nullable: an explicit null stays null.
      const targetsSelf =
        target.dag_id === ctx.ti.dagId &&
        target.task_id === ctx.ti.taskId &&
        target.run_id === ctx.ti.runId;
      const mapIndex =
        opts.mapIndex === undefined ? (targetsSelf ? ctx.ti.mapIndex : null) : opts.mapIndex;
      const msg: SetXCom = {
        type: "SetXCom",
        ...target,
        value: holdsXComSequence(opts.value)
          ? ((await materializeXComSequences(opts.value)) as JsonValue)
          : (opts.value as JsonValue),
        map_index: mapIndex === null || mapIndex < 0 ? null : mapIndex,
        ...(returnsDagResult && targetsSelf && { dag_result: true }),
      };
      await rpc("SetXCom", null, msg, () => undefined, "throw");
    },

    // ---- Control flow ----

    async skipDownstreamTasks(taskIds: readonly string[]): Promise<void> {
      if (taskIds.length === 0) return;
      const msg: SkipDownstreamTasks = { type: "SkipDownstreamTasks", tasks: [...taskIds] };
      await rpc("SkipDownstreamTasks", null, msg, () => undefined, "throw");
    },

    // ---- Dag runs ----

    async triggerDagRun(msg: Omit<TriggerDagRun, "type">) {
      const request: TriggerDagRun = { type: "TriggerDagRun", ...msg };
      const triggered = await rpc(
        "TriggerDagRun",
        null,
        request,
        () => "triggered" as const,
        "throw",
        "DAGRUN_ALREADY_EXISTS",
      );
      return triggered ?? "already_exists";
    },

    async getDagRunState(dagId: string, runId: string): Promise<string> {
      const msg: GetDagRunState = { type: "GetDagRunState", dag_id: dagId, run_id: runId };
      const state = await rpc(
        "GetDagRunState",
        "DagRunStateResult",
        msg,
        (body) => body!.state as string,
        "throw",
      );
      return state!;
    },

    async isDagPaused(dagId: string): Promise<boolean> {
      const msg: GetDag = { type: "GetDag", dag_id: dagId };
      const paused = await rpc(
        "GetDag",
        "DagResult",
        msg,
        (body) => body!.is_paused === true,
        "throw",
      );
      return paused!;
    },

    async getTaskRescheduleStartDate(tryNumber?: number): Promise<Date | null> {
      const msg: GetTaskRescheduleStartDate = {
        type: "GetTaskRescheduleStartDate",
        ti_id: tiId,
        try_number: tryNumber ?? ctx.ti.tryNumber,
      };
      return rpc(
        "GetTaskRescheduleStartDate",
        "TaskRescheduleStartDate",
        msg,
        (body) => fromWireDateTime(body?.start_date, "the reschedule start date"),
        "throw",
      );
    },

    async evaluateRetryPolicy(
      ref: PythonRetryPolicyForm,
      error: ErrorDescription,
    ): Promise<RetryDecision> {
      const msg: EvaluateRetryPolicy = {
        type: "EvaluateRetryPolicy",
        error: {
          language: "typescript",
          error_types: [...error.errorTypes] as [string, ...string[]],
          message: error.message,
          stack: error.stack,
        },
        ref: { path: ref.path, kwargs: { ...ref.kwargs } as Record<string, JsonValue> },
      };
      try {
        return await sidecarRequest(
          "EvaluateRetryPolicy",
          "RetryDecisionResult",
          msg,
          retryDecisionFromWire,
          null,
        );
      } catch (err) {
        throw new RetryPolicyRequestError(errorMessage(err), { cause: err });
      }
    },

    async getPreviousSuccessfulDagRun(): Promise<PreviousSuccessfulDagRun | null> {
      const msg: GetPrevSuccessfulDagRun = { type: "GetPrevSuccessfulDagRun", ti_id: tiId };
      return rpc(
        "GetPrevSuccessfulDagRun",
        "PrevSuccessfulDagRunResult",
        msg,
        (body) => fromWirePreviousDagRun(body as unknown as PrevSuccessfulDagRunResult),
        "throw",
      );
    },

    async setDagRunNote(note: string): Promise<void> {
      // A null note is a no-op on the server and a non-string never gets a reply.
      if (typeof note !== "string") {
        throw new TypeError(
          `Dag run note must be a string, got ${note === null ? "null" : typeof note}; ` +
            "pass an empty string to remove the note",
        );
      }
      if ([...note].length > DAG_RUN_NOTE_MAX_LENGTH) {
        throw new RangeError(`Dag run note must be at most ${DAG_RUN_NOTE_MAX_LENGTH} characters`);
      }
      const msg: UpdateDagRunNote = { type: "UpdateDagRunNote", ti_id: tiId, note };
      await rpc("UpdateDagRunNote", "OKResponse", msg, () => undefined, "throw");
    },

    async setRenderedMapIndex(label: string): Promise<void> {
      // The API server refuses an empty label, and a non-string never gets a reply.
      assertKey(label, "rendered map index label");
      const msg: SetRenderedMapIndex = { type: "SetRenderedMapIndex", rendered_map_index: label };
      await rpc("SetRenderedMapIndex", null, msg, () => undefined, "throw");
    },

    // ---- Task state store ----

    taskStateStore,

    // ---- Asset state store ----

    assetStateStore,

    // ---- Human-in-the-loop ----

    async createHITLDetail(msg: Omit<CreateHITLDetailPayload, "type">): Promise<void> {
      const request: CreateHITLDetailPayload = { type: "CreateHITLDetailPayload", ...msg };
      await rpc(
        "CreateHITLDetailPayload",
        "HITLDetailRequestResult",
        request,
        () => undefined,
        "throw",
      );
    },

    // ---- Assets ----

    async normalizeAssetUris(uris: readonly string[]): Promise<Readonly<Record<string, string>>> {
      const msg: NormalizeAssetUris = { type: "NormalizeAssetUris", uris: [...uris] };
      return sidecarRequest(
        "NormalizeAssetUris",
        "NormalizedAssetUris",
        msg,
        (body) => body.uris as Record<string, string>,
      );
    },

    async getAssetByName(name: string): Promise<AssetResult | null> {
      const msg: GetAssetByName = { type: "GetAssetByName", name };
      return rpc(
        "GetAssetByName",
        "AssetResult",
        msg,
        (body) => body as unknown as AssetResult,
        ASSET_ABSENT_POLICY,
      );
    },

    async getAssetByUri(uri: string): Promise<AssetResult | null> {
      const msg: GetAssetByUri = { type: "GetAssetByUri", uri };
      return rpc(
        "GetAssetByUri",
        "AssetResult",
        msg,
        (body) => body as unknown as AssetResult,
        ASSET_ABSENT_POLICY,
      );
    },

    async validateInletsAndOutlets(): Promise<readonly AssetProfile[]> {
      const msg: ValidateInletsAndOutlets = { type: "ValidateInletsAndOutlets", ti_id: tiId };
      const inactive = await rpc(
        "ValidateInletsAndOutlets",
        "InactiveAssetsResult",
        msg,
        (body) => (body?.inactive_assets ?? []) as AssetProfile[],
        "throw",
      );
      return inactive ?? [];
    },

    async getAssetEventByAsset(asset, request): Promise<AssetEvent[]> {
      const msg: GetAssetEventByAsset = {
        type: "GetAssetEventByAsset",
        name: asset.name,
        uri: asset.uri,
        ...request,
      };
      const events = await rpc(
        "GetAssetEventByAsset",
        "AssetEventsResult",
        msg,
        readAssetEvents,
        "throw",
      );
      return events!;
    },

    async getAssetEventByAssetAlias(aliasName, request): Promise<AssetEvent[]> {
      const msg: GetAssetEventByAssetAlias = {
        type: "GetAssetEventByAssetAlias",
        alias_name: aliasName,
        ...request,
      };
      const events = await rpc(
        "GetAssetEventByAssetAlias",
        "AssetEventsResult",
        msg,
        readAssetEvents,
        "throw",
      );
      return events!;
    },

    inletEvents(asset: AssetLike): InletEventAccessor {
      if (assets === undefined) {
        throw new Error("No asset is an inlet of this task: the client was given no task assets");
      }
      return new InletEventsAccessor(assets.inletTarget(asset), (target, request) =>
        target.kind === "alias"
          ? client.getAssetEventByAssetAlias(target.name, request)
          : client.getAssetEventByAsset(target, request),
      );
    },

    // ---- Connections ----

    async getConnection(connId: string): Promise<ConnectionResult | null> {
      const msg: GetConnection = { type: "GetConnection", conn_id: connId };
      return rpc(
        "GetConnection",
        "ConnectionResult",
        msg,
        (body) => fromWireConnection(body as unknown as WireConnectionResult),
        CONNECTION_ABSENT_POLICY,
      );
    },

    async getConnectionOrThrow(connId: string): Promise<ConnectionResult> {
      const connection = await client.getConnection(connId);
      if (connection == null) throw new ConnectionNotFoundError(connId);
      return connection;
    },
  };
  return client;
}

// -------- Error handling (two functions) --------
//
// parseFrameError: extract a structured error from the frame (once).
// isAbsent: decide, per operation policy, if the error means "absent" (a
//           lookup returns null) or "failed" (throw).

interface FrameError {
  code: string;
  statusCode?: number;
  /** What the supervisor said went wrong, when it said. */
  message?: string;
}

/** Extract the error code and optional HTTP status from a response frame.
 *  Returns `null` for non-error frames. */
export function parseFrameError(frame: { body: unknown; error?: unknown }): FrameError | null {
  // Case 1: error field on the frame itself
  if (frame.error != null) {
    if (typeof frame.error === "string") return { code: frame.error };
    if (typeof frame.error === "object") {
      const e = frame.error as Record<string, unknown>;
      if (typeof e.error === "string") return errorOf(e.error, e.detail);
    }
  }
  // Case 2: ErrorResponse in body
  const body = frame.body as Record<string, unknown> | null;
  if (body?.type === "ErrorResponse" && typeof body.error === "string") {
    return errorOf(body.error, body.detail);
  }
  return null;
}

function errorOf(code: string, detail: unknown): FrameError {
  const { status_code: statusCode, message } = (detail ?? {}) as {
    status_code?: number;
    message?: unknown;
  };
  return { code, statusCode, ...(typeof message === "string" && { message }) };
}

/** Is this error "absent" for `policy` (caller should get null, not a throw)?
 *  The supervisor wraps API server 404s as API_SERVER_ERROR with
 *  detail.status_code=404 (supervisor.py: WatchedSubprocess.handle_requests). */
function isAbsent(
  err: FrameError,
  policy: { codes: readonly string[]; apiServer404: boolean },
): boolean {
  if (policy.codes.includes(err.code)) return true;
  return policy.apiServer404 && err.code === "API_SERVER_ERROR" && err.statusCode === 404;
}
