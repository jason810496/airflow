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

// The one place a failed task ends. Every failure the runtime reports as a retry, a failure or a
// reschedule goes through `handleFailure`: it skips the policy for a `FailTaskError`, asks the task's
// retry policy for the rest, and builds the message from the decision. The error's text goes to the
// task log only. See airflow-core/adr/lang-sdk/0021-retry-policies-across-lang-sdks.md.

import type { LoopDecisionPayload } from "../generated/supervisor.js";
import { getNumberEnv } from "../sdk/env.js";
import { getDagTaskRecords, getEffectiveRetryPolicy, type Dag } from "../sdk/dag.js";
import { errorMessage, errorStack } from "../sdk/error-message.js";
import type { RetryContext, RetryPolicy } from "../sdk/retry.js";
import type { TaskContext } from "../sdk/task.js";
import type { CoordinatorClient } from "./client.js";
import type { LogChannel } from "./log-channel.js";
import type { StartupDetails } from "./protocol.js";
import {
  buildFailedState,
  buildOutcome,
  buildStandardFailure,
  evaluatePolicy,
  isFailTaskError,
  withError,
  type FailureOutcome,
  type OutcomeEnv,
  type PolicyDeps,
} from "./retry-eval.js";

const DEFAULT_RETRIES_ENV = "AIRFLOW__CORE__DEFAULT_TASK_RETRIES";
const DEFAULT_RETRY_DELAY_ENV = "AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY";
const FALLBACK_RETRY_DELAY_SECONDS = 300;

/** What a Dag says about how a task is retried. */
export interface RetrySettings {
  /** The task's policy, or else its Dag's. None when the task has no policy. */
  readonly policy?: RetryPolicy;
  /** The task's `retries`. Without one, the configured default applies. */
  readonly retries?: number;
  /** The task's `retryDelay` in seconds. Without one, the configured default applies. */
  readonly retryDelay?: number;
}

/** What `handleFailure` needs from the task run. */
export interface FailureHost {
  readonly details: StartupDetails;
  readonly logs: LogChannel;
  /**
   * The task's context. A failure before it exists, such as one that reads the Dag, has nothing to
   * hand a policy, so the standard retry logic applies.
   */
  readonly ctx?: TaskContext;
  /**
   * Asked for the first reschedule date of a task that a policy reschedules with a timeout, and for
   * what a Python retry policy decides.
   */
  readonly client?: Pick<CoordinatorClient, "getTaskRescheduleStartDate" | "evaluateRetryPolicy">;
  readonly settings?: RetrySettings;
}

/** Internal: the retry settings of task `taskId` of `dag`, or none for a task of a Python Dag. */
export function retrySettingsOf(dag: Dag | undefined, taskId: string): RetrySettings | undefined {
  if (dag === undefined) return undefined;
  const spec = getDagTaskRecords(dag).get(taskId)?.spec;
  const policy = getEffectiveRetryPolicy(dag, taskId);
  return {
    ...(policy !== undefined && { policy }),
    ...(spec?.retries !== undefined && { retries: spec.retries }),
    ...(spec?.retryDelay !== undefined && { retryDelay: spec.retryDelay }),
  };
}

export interface FailureOptions {
  /** Set to `false` to skip the policy and the retry, as for a failure that a retry cannot fix. */
  readonly retry?: false;
  /** What a loop's gate tells core with its failure. */
  readonly loopDecision?: LoopDecisionPayload;
}

function toDate(value: string | null | undefined): Date | null {
  if (!value) return null;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? null : date;
}

function outcomeEnv(host: FailureHost, shouldRetry: boolean): OutcomeEnv {
  const { details, logs, client, settings } = host;
  const context = details.ti_context;
  return {
    shouldRetry,
    maxTries: context.max_tries,
    retries: settings?.retries ?? getNumberEnv(DEFAULT_RETRIES_ENV, 0),
    retryDelay:
      settings?.retryDelay ?? getNumberEnv(DEFAULT_RETRY_DELAY_ENV, FALLBACK_RETRY_DELAY_SECONDS),
    rescheduleCount: context.task_reschedule_count ?? 0,
    firstRescheduleStart: toDate(context.first_task_reschedule_start_date),
    lookupFirstReschedule: async (tryNumber) => {
      if (client === undefined) throw new Error("no supervisor client to ask");
      return client.getTaskRescheduleStartDate(tryNumber);
    },
    now: () => new Date(),
    log: logs,
  };
}

function policyDeps({ logs, client }: FailureHost): PolicyDeps {
  return {
    log: logs,
    evaluateRef: async (ref, error) => {
      if (client === undefined) throw new Error("no supervisor client to ask");
      return client.evaluateRetryPolicy(ref, error);
    },
  };
}

/**
 * The message that ends a task that failed with `err`, which may be any thrown value.
 *
 * A `FailTaskError` fails the task at once, and so does `retry: false`. Otherwise the task's policy
 * decides, and a task with no policy takes the standard logic: a retry when it has one left. A policy
 * that throws, or a message that cannot be built, falls back to the standard logic too, so a policy
 * never fails the task for its own faults. The policy runs after the task's code returned or was
 * stopped, so an abort that already fired does not cut it short.
 *
 * A failure or retry message also carries the text of `err` as its `error`, for the task's failure
 * and retry callbacks.
 */
export async function handleFailure(
  host: FailureHost,
  err: unknown,
  options: FailureOptions = {},
): Promise<FailureOutcome> {
  return withError(await decideFailure(host, err, options), err);
}

async function decideFailure(
  host: FailureHost,
  err: unknown,
  options: FailureOptions,
): Promise<FailureOutcome> {
  const { details, logs, ctx, settings } = host;
  const shouldRetry = details.ti_context.should_retry === true;
  if (options.retry === false || isFailTaskError(err)) {
    return buildFailedState({
      ...(options.loopDecision !== undefined && { loopDecision: options.loopDecision }),
    });
  }
  const policy = settings?.policy;
  if (policy === undefined || ctx === undefined) return buildStandardFailure(shouldRetry);
  try {
    const retryContext: RetryContext = Object.freeze({
      tryNumber: ctx.ti.tryNumber,
      maxTries: ctx.ti.maxTries,
      ti: ctx.ti,
    });
    const decision = await evaluatePolicy(policy, err, retryContext, policyDeps(host));
    logs.info("Retry policy decision", {
      task_id: ctx.ti.taskId,
      action: decision.action,
      ...(decision.reason !== undefined && { reason: decision.reason }),
    });
    return await buildOutcome(decision, outcomeEnv(host, shouldRetry));
  } catch (evalError) {
    logs.error("Retry policy evaluation failed, so the standard retry logic applies", {
      task_id: ctx.ti.taskId,
      error: errorMessage(evalError),
      stack: errorStack(evalError),
    });
    return buildStandardFailure(shouldRetry);
  }
}
