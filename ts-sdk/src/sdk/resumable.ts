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

// Resumable jobs: a task that submits one external job survives a worker crash by keeping the
// job's ID in the task state store. The retry reads the ID back and reconnects instead of
// submitting a second job. This is the TypeScript counterpart of Python's `ResumableJobMixin`.

import type { TaskStateStore } from "./client.js";
import type { JsonValue } from "./client-types.js";
import {
  DURABLE_RECORD_KEY,
  recordPollFailure,
  recordPollOutcome,
  recordTry,
  type DurableDecision,
} from "./resumable-record.js";
import { getClient } from "./task.js";

const DEFAULT_EXTERNAL_ID_KEY = "remote_job_id";

/**
 * One job in an external system, such as a Spark application or a cloud batch run.
 *
 * The methods take no context argument. Call `getContext()` and `getClient()` inside them like
 * any other task code. Statuses are the external system's own strings.
 */
export interface ResumableJob<TId extends NonNullable<JsonValue>, TResult> {
  /** Submit the job and return its ID. The ID must not be `null` or `undefined`. */
  submitJob(): Promise<TId>;
  /** Read the job's current status from the external system. */
  getJobStatus(id: TId): Promise<string>;
  /** Whether a job with this status is still running, so a retry can reconnect to it. */
  isJobActive(status: string): boolean;
  /** Whether a job with this status finished successfully. */
  isJobSucceeded(status: string): boolean;
  /** Wait until the job ends. Throw when it fails. */
  pollUntilComplete(id: TId): Promise<void>;
  /** Read the result of a finished job. {@link executeResumable} returns it. */
  getJobResult(id: TId): Promise<TResult>;
}

/** Options of {@link executeResumable}. */
export interface ResumableOptions {
  /**
   * Task state store key that holds the job ID. Default `"remote_job_id"`.
   *
   * Renaming it on a deployed task loses track of the jobs already running under the old key.
   * The key `"__airflow_durable__"` is reserved.
   */
  externalIdKey?: string;
  /**
   * Keep the job ID so a retry can reconnect to it. Default `true`.
   *
   * With `false` the helper only submits the job, waits for it and returns its result. It keeps
   * no job ID and no history.
   */
  durable?: boolean;
  /**
   * Let a retry resume a failed job instead of submitting a new one, for a job that supports it.
   * Default `true`. A job that does not support it is not affected.
   */
  resumeOnRetry?: boolean;
}

function requireBoolean(name: string, value: unknown): void {
  if (typeof value !== "boolean") {
    throw new TypeError(`${name} must be a boolean, got ${typeof value}`);
  }
}

function requireKey(key: unknown): asserts key is string {
  if (typeof key !== "string") {
    throw new TypeError(`externalIdKey must be a string, got ${typeof key}`);
  }
  if (key === "") throw new RangeError("externalIdKey must not be empty");
  if (key === DURABLE_RECORD_KEY) {
    throw new RangeError(`externalIdKey is reserved: ${DURABLE_RECORD_KEY} holds the job history`);
  }
}

function requireJobId<TId>(id: TId | null | undefined): TId {
  if (id == null) throw new TypeError(`submitJob must return a job ID, got ${String(id)}`);
  return id;
}

// Poll a job a retry reconnected to and record how that ended for the log page.
async function watchJob<TId extends NonNullable<JsonValue>, TResult>(
  job: ResumableJob<TId, TResult>,
  store: TaskStateStore,
  decision: DurableDecision,
  id: TId,
): Promise<TResult> {
  try {
    await job.pollUntilComplete(id);
  } catch (error) {
    await recordPollFailure(store, job, decision, id);
    throw error;
  }
  await recordPollOutcome(store, job, decision, id);
  return job.getJobResult(id);
}

function describeJob(key: string, id: JsonValue, status?: string): string {
  const suffix = status === undefined ? "" : ` status=${status}`;
  return `externalIdKey=${key} externalId=${JSON.stringify(id)}${suffix}`;
}

/**
 * Run an external job so that a retry of the task reconnects to it instead of starting it again.
 *
 * The first try submits the job, stores its ID in the task state store, waits for it and returns
 * its result. A retry reads the ID back and looks at the job:
 *
 * - Running: wait for it, then return its result.
 * - Succeeded: return its result without waiting.
 * - Failed or unknown: submit a new job.
 *
 * A status check that throws fails the try, because guessing could start a second job. To stop
 * waiting when the task is cancelled or times out, check `getContext().signal` in
 * `pollUntilComplete`.
 *
 * Each try also leaves a record of what it did with the job, which the Airflow UI shows on the
 * task's log page as a banner. A record that cannot be written is logged and does not fail the task.
 *
 * ```ts
 * dag.task("run_spark", () =>
 *   executeResumable(
 *     {
 *       submitJob: () => spark.submit(appSpec),
 *       getJobStatus: (id) => spark.status(id),
 *       isJobActive: (status) => status === "SUBMITTED" || status === "RUNNING",
 *       isJobSucceeded: (status) => status === "FINISHED",
 *       pollUntilComplete: (id) => spark.waitFor(id),
 *       getJobResult: async () => undefined,
 *     },
 *     { externalIdKey: "spark_app_id" },
 *   ),
 * );
 * ```
 *
 * A worker that dies after the job is submitted and before its ID is stored cannot be
 * recovered: the retry submits the job again.
 *
 * @throws `TypeError` when `externalIdKey` is not a string, an option that should be a boolean
 * is not, or `submitJob` returns `null` or `undefined`.
 * @throws `RangeError` when `externalIdKey` is empty or reserved.
 * @throws when called outside a task handler and `durable` is not `false`.
 */
export async function executeResumable<TId extends NonNullable<JsonValue>, TResult>(
  job: ResumableJob<TId, TResult>,
  options: ResumableOptions = {},
): Promise<TResult> {
  const { externalIdKey = DEFAULT_EXTERNAL_ID_KEY, durable = true, resumeOnRetry = true } = options;
  requireKey(externalIdKey);
  requireBoolean("durable", durable);
  requireBoolean("resumeOnRetry", resumeOnRetry);

  if (!durable) {
    const id = requireJobId(await job.submitJob());
    await job.pollUntilComplete(id);
    return job.getJobResult(id);
  }

  const store = getClient().taskStateStore;
  const stored = await store.get<TId>(externalIdKey);
  let replacedId: TId | null = null;
  if (stored != null) {
    const status = await job.getJobStatus(stored);
    if (job.isJobActive(status)) {
      console.info(`Reconnecting to existing job ${describeJob(externalIdKey, stored, status)}`);
      await recordTry(store, "reconnected", stored, { status: "running" });
      return watchJob(job, store, "reconnected", stored);
    }
    if (job.isJobSucceeded(status)) {
      console.info(
        `Job already completed successfully, skipping resubmission ${describeJob(externalIdKey, stored)}`,
      );
      await recordTry(store, "already_succeeded", stored, { status: "success" });
      return job.getJobResult(stored);
    }
    console.info(
      `Prior job in terminal state, resubmitting fresh ${describeJob(externalIdKey, stored, status)}`,
    );
    replacedId = stored;
  }

  const id = requireJobId(await job.submitJob());
  await store.set(externalIdKey, id);
  await recordTry(store, replacedId === null ? "submitted" : "resubmitted", id, {
    previousExternalId: replacedId,
  });
  await job.pollUntilComplete(id);
  return job.getJobResult(id);
}
