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

// Coordinator message types over the generated supervisor wire schema.
//
// The generated schema is authoritative for field names and payload shapes.
// This module keeps the runtime decoder next to the generated type exports
// used by the coordinator client.

import type {
  AwaitInputTask,
  StartupDetails,
  DagCallbackStartupDetails,
  DagFileParseRequest,
  DeadlineCallbackStartupDetails,
  ErrorResponse,
  DagFileParsingResult,
  DeferTask,
  RescheduleTask,
  RetryTask,
  SucceedTask,
  TaskCallbackStartupDetails,
  TaskState,
} from "../generated/supervisor.js";

export { SUPERVISOR_API_VERSION } from "../generated/supervisor.js";

// -------- Re-exports — supervisor frames --------

export type {
  StartupDetails,
  DagCallbackStartupDetails,
  DagFileParseRequest,
  DeadlineCallbackStartupDetails,
  ErrorResponse,
  TaskCallbackStartupDetails,
} from "../generated/supervisor.js";

// -------- Re-exports — runtime responses --------

export type {
  DagFileParsingResult,
  DeferTask,
  RescheduleTask,
  RetryTask,
  SucceedTask,
  TaskState,
} from "../generated/supervisor.js";

// -------- Re-exports — what the runtime tells the supervisor --------

export type { PlaceholderDag, TaskStarted } from "../generated/supervisor.js";

// -------- Re-exports — client RPC payloads --------

export type {
  VariableResult,
  XComResult,
  ConnectionResult,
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
  DagRunStateResult,
  GetTaskRescheduleStartDate,
  TaskRescheduleStartDate,
  EvaluateRetryPolicy,
  RetryDecisionResult,
  GetDag,
  DagResult,
  GetPrevSuccessfulDagRun,
  PrevSuccessfulDagRunResult,
  UpdateDagRunNote,
  SetRenderedMapIndex,
  ClearTaskStateStore,
  DeleteTaskStateStore,
  GetTaskStateStore,
  SetTaskStateStore,
  TaskStateStoreResult,
  CreateHITLDetailPayload,
  HITLDetailRequestResult,
  AssetEventDagRunReference,
  AssetEventResponse,
  AssetEventsResult,
  AssetProfile,
  AssetResult,
  GetAssetByName,
  GetAssetByUri,
  GetAssetEventByAsset,
  GetAssetEventByAssetAlias,
  InactiveAssetsResult,
  NormalizeAssetUris,
  NormalizedAssetUris,
  TaskAssets,
  ValidateInletsAndOutlets,
} from "../generated/supervisor.js";

// -------- Frames from supervisor --------

type WithRequiredType<T extends { type?: unknown }> = Omit<T, "type"> & {
  type: NonNullable<T["type"]>;
};

/** The startup message of a run that executes callbacks outside a task's own run. */
export type CallbackStartupDetails =
  | WithRequiredType<TaskCallbackStartupDetails>
  | WithRequiredType<DagCallbackStartupDetails>
  | WithRequiredType<DeadlineCallbackStartupDetails>;

export type MsgFromSupervisor =
  | WithRequiredType<StartupDetails>
  | WithRequiredType<DagFileParseRequest>
  | WithRequiredType<ErrorResponse>
  | CallbackStartupDetails;

// -------- Frames to supervisor --------

export type RuntimeTaskState = WithRequiredType<TaskState>;
export type RuntimeRetryTask = WithRequiredType<RetryTask>;
export type RuntimeDeferTask = WithRequiredType<DeferTask>;
export type RuntimeRescheduleTask = WithRequiredType<RescheduleTask>;
export type RuntimeAwaitInputTask = WithRequiredType<AwaitInputTask>;
export type RuntimeSucceedTask = WithRequiredType<SucceedTask> & {
  task_outlets: NonNullable<SucceedTask["task_outlets"]>;
  outlet_events: NonNullable<SucceedTask["outlet_events"]>;
};
export type RuntimeDagFileParsingResult = WithRequiredType<DagFileParsingResult>;

// -------- Decoder: raw map → typed message --------

export function asMsgFromSupervisor(raw: unknown): MsgFromSupervisor {
  const body = normalizeBody(raw);
  switch (body.type) {
    case "StartupDetails":
    case "DagFileParseRequest":
    case "ErrorResponse":
    case "TaskCallbackStartupDetails":
    case "DagCallbackStartupDetails":
    case "DeadlineCallbackStartupDetails":
      return body as unknown as MsgFromSupervisor;
    default:
      throw new Error(`Unsupported supervisor message type: ${JSON.stringify(body.type)}`);
  }
}

function normalizeBody(raw: unknown): { type: string; [k: string]: unknown } {
  if (raw === null || typeof raw !== "object") {
    throw new Error(`Frame body must be a map, got ${typeof raw}`);
  }
  const mapLike = raw as Record<string, unknown>;
  const type = mapLike["type"];
  if (typeof type !== "string") {
    throw new Error(
      `Frame body missing string 'type'; got keys: ${Object.keys(mapLike).join(",")}`,
    );
  }
  return { ...mapLike, type };
}
