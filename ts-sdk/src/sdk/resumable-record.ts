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

// The durable execution record: what each try of a resumable task did with its external job.
// The Airflow UI reads it for the banner on the task's log page, so the shape is the one Python's
// `ResumableJobMixin` writes under the same task state store key. It only feeds the UI, so a
// failure to read or write it is logged and never fails the task.

import { isDeepStrictEqual } from "node:util";

import type { TaskStateStore } from "./client.js";
import type { JsonValue } from "./client-types.js";
import type { ResumableJob } from "./resumable.js";
import { getContext } from "./task.js";

/** Task state store key of the durable execution record. `externalIdKey` cannot use it. */
export const DURABLE_RECORD_KEY = "__airflow_durable__";

/** What a try did with the external job. */
export type DurableDecision =
  "submitted" | "resubmitted" | "reconnected" | "already_succeeded" | "resumed";

/** An Airflow state, not the job's own status string, so the UI can render it. */
export type DurableStatus = "running" | "success" | "failed";

export interface RecordTryOptions {
  readonly status?: DurableStatus;
  /** The job this try replaced or resumed under a new ID. */
  readonly previousExternalId?: JsonValue | undefined;
}

type StoredTry = { [key: string]: JsonValue };

type StatusReader<TId extends NonNullable<JsonValue>> = Pick<
  ResumableJob<TId, unknown>,
  "getJobStatus" | "isJobActive" | "isJobSucceeded"
>;

function isPlainObject(value: unknown): value is { [key: string]: unknown } {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** The message of a thrown value, for log lines. */
export function describeError(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function readTries(stored: unknown): StoredTry[] {
  if (!isPlainObject(stored) || !Array.isArray(stored.tries)) return [];
  return stored.tries.filter(isPlainObject) as StoredTry[];
}

// A try that reconnects keeps the submit time of the try that started the job. It is looked up per
// job ID, so a later resubmit cannot change the time an earlier try shows.
function findSubmitTime(tries: readonly StoredTry[], externalId: JsonValue): string | null {
  for (const entry of tries.toReversed()) {
    const submittedAt = entry.submitted_at;
    if (
      typeof submittedAt === "string" &&
      submittedAt !== "" &&
      isDeepStrictEqual(entry.external_id, externalId)
    ) {
      return submittedAt;
    }
  }
  return null;
}

/**
 * Record what this try did with the job. A later record for the same try replaces the earlier one.
 * A reconnect that ends in success also records how long the job had been running as saved time.
 */
export async function recordTry(
  store: TaskStateStore,
  decision: DurableDecision,
  externalId: JsonValue,
  { status, previousExternalId }: RecordTryOptions = {},
): Promise<void> {
  try {
    const now = new Date();
    const tryNumber = getContext().ti.tryNumber;
    const tries = readTries(await store.get(DURABLE_RECORD_KEY)).filter(
      (entry) => entry.try_number !== tryNumber,
    );
    const submittedAt =
      decision === "submitted" || decision === "resubmitted"
        ? now.toISOString()
        : findSubmitTime(tries, externalId);
    const submittedMs = submittedAt === null ? Number.NaN : Date.parse(submittedAt);
    const savedSeconds =
      decision === "reconnected" && status === "success" && !Number.isNaN(submittedMs)
        ? (now.getTime() - submittedMs) / 1000
        : null;
    tries.push({
      try_number: tryNumber,
      decision,
      external_id: externalId,
      status: status ?? null,
      submitted_at: submittedAt,
      saved_seconds: savedSeconds,
      ...(previousExternalId != null ? { previous_external_id: previousExternalId } : {}),
    });
    await store.set(DURABLE_RECORD_KEY, { tries });
  } catch (error) {
    console.warn(`Could not record durable execution history: ${describeError(error)}`);
  }
}

/**
 * Record success when polling returns and the job is no longer active. A job that is still active
 * stays recorded as running.
 */
export async function recordPollOutcome<TId extends NonNullable<JsonValue>>(
  store: TaskStateStore,
  job: StatusReader<TId>,
  decision: DurableDecision,
  externalId: TId,
  previousExternalId?: JsonValue,
): Promise<void> {
  try {
    if (job.isJobActive(await job.getJobStatus(externalId))) return;
  } catch (error) {
    console.warn(
      `Could not read job status for durable execution history: ${describeError(error)}`,
    );
    return;
  }
  await recordTry(store, decision, externalId, { status: "success", previousExternalId });
}

/**
 * Record `failed` only when the job ended without success. A wait that times out raises while the
 * job still runs, and a job that finished anyway did not fail the try.
 */
export async function recordPollFailure<TId extends NonNullable<JsonValue>>(
  store: TaskStateStore,
  job: StatusReader<TId>,
  decision: DurableDecision,
  externalId: TId,
  previousExternalId?: JsonValue,
): Promise<void> {
  try {
    const status = await job.getJobStatus(externalId);
    if (job.isJobActive(status) || job.isJobSucceeded(status)) return;
  } catch (error) {
    console.warn(
      `Could not read job status for durable execution history: ${describeError(error)}`,
    );
    return;
  }
  await recordTry(store, decision, externalId, { status: "failed", previousExternalId });
}
