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

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  handleFailure,
  retrySettingsOf,
  type FailureHost,
  type RetrySettings,
} from "../../src/coordinator/failure.js";
import type { LogChannel } from "../../src/coordinator/log-channel.js";
import type { StartupDetails } from "../../src/coordinator/protocol.js";
import { describeError } from "../../src/coordinator/retry-eval.js";
import { Dag } from "../../src/sdk/dag.js";
import { retryPolicyRef } from "../../src/sdk/python.js";
import {
  FailTaskError,
  RetryDecision,
  RetryPolicy,
  RetryRule,
  type RetryContext,
  type RetryPolicyFn,
} from "../../src/sdk/retry.js";
import type { TaskContext } from "../../src/sdk/task.js";

const NOW = new Date("2026-12-16T10:00:00.000Z");

class RateLimitError extends Error {}
class BusyError extends Error {}

interface HostOptions {
  readonly shouldRetry?: boolean;
  readonly maxTries?: number;
  readonly rescheduleCount?: number;
  readonly firstRescheduleStart?: string;
  readonly settings?: RetrySettings;
  readonly withContext?: boolean;
  readonly signal?: AbortSignal;
}

function makeHost(options: HostOptions = {}) {
  const logs = { info: vi.fn(), warning: vi.fn(), error: vi.fn() };
  const getTaskRescheduleStartDate = vi.fn(async (): Promise<Date | null> => null);
  const evaluateRetryPolicy = vi.fn(async (): Promise<RetryDecision> => RetryDecision.default());
  const ti = { taskId: "t", tryNumber: 2, maxTries: options.maxTries ?? 3 };
  const ctx = {
    ti,
    signal: options.signal ?? new AbortController().signal,
  } as unknown as TaskContext;
  const details = {
    ti: { id: "ti-1", task_id: "t", try_number: 2 },
    ti_context: {
      should_retry: options.shouldRetry ?? true,
      max_tries: options.maxTries ?? 3,
      task_reschedule_count: options.rescheduleCount ?? 0,
      ...(options.firstRescheduleStart !== undefined && {
        first_task_reschedule_start_date: options.firstRescheduleStart,
      }),
    },
  } as unknown as StartupDetails;
  const host: FailureHost = {
    details,
    logs: logs as unknown as LogChannel,
    ...(options.withContext !== false && {
      ctx,
      client: { getTaskRescheduleStartDate, evaluateRetryPolicy },
    }),
    ...(options.settings && { settings: options.settings }),
  };
  return { host, logs, ti, ctx, getTaskRescheduleStartDate, evaluateRetryPolicy };
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(NOW);
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllEnvs();
});

describe("handleFailure", () => {
  describe("a task with no policy", () => {
    it("retries when it has a retry left, with no reason", async () => {
      const { host } = makeHost();

      const outcome = await handleFailure(host, new Error("the error's own text"));

      expect(outcome).toEqual({
        type: "RetryTask",
        end_date: NOW.toISOString(),
        error: "the error's own text",
      });
      expect(outcome).not.toHaveProperty("retry_reason");
    });

    it("fails when it has no retry left", async () => {
      const { host } = makeHost({ shouldRetry: false });

      expect(await handleFailure(host, new Error("x"))).toEqual({
        type: "TaskState",
        state: "failed",
        end_date: NOW.toISOString(),
        error: "x",
      });
    });

    it("takes the standard logic before the context exists, though the settings have a policy", async () => {
      const policy = vi.fn(() => RetryDecision.fail("never asked"));
      const { host } = makeHost({ withContext: false, settings: { policy } });

      expect(await handleFailure(host, new Error("x"))).toMatchObject({ type: "RetryTask" });
      expect(policy).not.toHaveBeenCalled();
    });
  });

  describe("a failure that skips the policy", () => {
    const policy = vi.fn(() => RetryDecision.retry({ delay: 9, reason: "asked" }));

    beforeEach(() => {
      policy.mockClear();
    });

    it("fails a FailTaskError at once, though a retry is left", async () => {
      const { host } = makeHost({ settings: { policy } });

      expect(await handleFailure(host, new FailTaskError("REGION is not set"))).toEqual({
        type: "TaskState",
        state: "failed",
        end_date: NOW.toISOString(),
        error: "REGION is not set",
      });
      expect(policy).not.toHaveBeenCalled();
    });

    it("fails a subclass of FailTaskError the same way", async () => {
      class QuotaExhausted extends FailTaskError {}
      const { host } = makeHost({ settings: { policy } });

      expect(await handleFailure(host, new QuotaExhausted())).toMatchObject({
        type: "TaskState",
        state: "failed",
      });
      expect(policy).not.toHaveBeenCalled();
    });

    it("fails without a retry or the policy when retry is false, and keeps a loop decision", async () => {
      const { host } = makeHost({ settings: { policy } });
      const loopDecision = { stop: false, reason: "never" };

      expect(await handleFailure(host, new Error("x"), { retry: false, loopDecision })).toEqual({
        type: "TaskState",
        state: "failed",
        end_date: NOW.toISOString(),
        loop_decision: loopDecision,
        error: "x",
      });
      expect(policy).not.toHaveBeenCalled();
    });
  });

  describe("a task with a policy", () => {
    it("builds the message from the decision", async () => {
      const policy: RetryPolicyFn = () => RetryDecision.retry({ delay: 4, reason: "rate limited" });
      const { host, logs } = makeHost({ settings: { policy } });

      expect(await handleFailure(host, new RateLimitError("429"))).toEqual({
        type: "RetryTask",
        end_date: NOW.toISOString(),
        retry_delay_seconds: 4,
        retry_reason: "rate limited",
        error: "429",
      });
      expect(logs.info).toHaveBeenCalledWith("Retry policy decision", {
        task_id: "t",
        action: "retry",
        reason: "rate limited",
      });
    });

    it("gives the policy the try, the retries and the task instance, and the thrown value", async () => {
      const seen: unknown[] = [];
      const policy: RetryPolicyFn = (error, ctx) => {
        seen.push(error, ctx);
        return RetryDecision.default();
      };
      const { host, ti } = makeHost({ settings: { policy }, maxTries: 5 });
      const thrown = { code: 429 };

      await handleFailure(host, thrown);

      const [error, ctx] = seen as [unknown, RetryContext];
      expect(error).toBe(thrown);
      expect(ctx).toMatchObject({ tryNumber: 2, maxTries: 5 });
      expect(ctx.ti).toBe(ti);
      expect(Object.isFrozen(ctx)).toBe(true);
    });

    it("sends no reason for a default decision, though it logs one", async () => {
      const policy = RetryPolicy.chain(
        RetryPolicy.rules(RetryRule.on(RateLimitError, RetryDecision.retry())),
      );
      const { host, logs } = makeHost({ settings: { policy } });

      const outcome = await handleFailure(host, new Error("x"));

      expect(outcome).toEqual({ type: "RetryTask", end_date: NOW.toISOString(), error: "x" });
      expect(logs.info).toHaveBeenCalledWith("Retry policy decision", {
        task_id: "t",
        action: "default",
        reason: "no policy decided (RetryRules: no decision)",
      });
    });

    it("fails a fail decision though a retry is left, with its reason", async () => {
      const policy = RetryPolicy.rules(RetryRule.on(RateLimitError, RetryDecision.fail("quota")));
      const { host } = makeHost({ settings: { policy } });

      expect(await handleFailure(host, new RateLimitError("x"))).toEqual({
        type: "TaskState",
        state: "failed",
        end_date: NOW.toISOString(),
        retry_reason: "quota",
        error: "x",
      });
    });

    it("still evaluates it after the task's signal aborted", async () => {
      const controller = new AbortController();
      controller.abort(new Error("Task aborted by SIGTERM"));
      const policy = vi.fn(() => RetryDecision.retry({ reason: "after the abort" }));
      const { host } = makeHost({ settings: { policy }, signal: controller.signal });

      expect(await handleFailure(host, new Error("aborted"))).toMatchObject({
        type: "RetryTask",
        retry_reason: "after the abort",
      });
    });

    it("falls back to the standard logic for a policy that throws", async () => {
      const policy: RetryPolicyFn = () => {
        throw new Error("bug in the policy");
      };
      const { host, logs } = makeHost({ settings: { policy } });

      expect(await handleFailure(host, new Error("x"))).toEqual({
        type: "RetryTask",
        end_date: NOW.toISOString(),
        error: "x",
      });
      expect(logs.error).toHaveBeenCalledWith("Retry policy raised", expect.anything());
    });

    it("falls back to the standard logic when the message cannot be built", async () => {
      vi.stubEnv("AIRFLOW__CORE__DEFAULT_TASK_RETRIES", "many");
      const policy: RetryPolicyFn = () => RetryDecision.retry({ reason: "r" });
      const { host, logs } = makeHost({ settings: { policy }, shouldRetry: false });

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        type: "TaskState",
        state: "failed",
      });
      expect(logs.error).toHaveBeenCalledWith(
        "Retry policy evaluation failed, so the standard retry logic applies",
        expect.objectContaining({
          error: expect.stringContaining("AIRFLOW__CORE__DEFAULT_TASK_RETRIES"),
        }),
      );
    });
  });

  describe("a Python reference", () => {
    const ref = retryPolicyRef("airflow.providers.common.ai.policies.retry.LLMRetryPolicy", {
      llm_conn_id: "pydanticai_default",
    });

    it("asks Airflow with the path, the arguments and the described error", async () => {
      const { host, evaluateRetryPolicy } = makeHost({ settings: { policy: ref } });
      const error = new RateLimitError("429");
      evaluateRetryPolicy.mockResolvedValue(RetryDecision.fail("not transient"));

      expect(await handleFailure(host, error)).toEqual({
        type: "TaskState",
        state: "failed",
        end_date: NOW.toISOString(),
        retry_reason: "not transient",
        error: "429",
      });
      expect(evaluateRetryPolicy).toHaveBeenCalledExactlyOnceWith(
        {
          path: "airflow.providers.common.ai.policies.retry.LLMRetryPolicy",
          kwargs: { llm_conn_id: "pydanticai_default" },
        },
        describeError(error),
      );
    });

    it("builds the message from what it answers, a retry delay included", async () => {
      const { host, evaluateRetryPolicy } = makeHost({ settings: { policy: ref } });
      evaluateRetryPolicy.mockResolvedValue(RetryDecision.retry({ delay: 2, reason: "transient" }));

      expect(await handleFailure(host, new Error("503"))).toEqual({
        type: "RetryTask",
        end_date: NOW.toISOString(),
        retry_delay_seconds: 2,
        retry_reason: "transient",
        error: "503",
      });
    });

    it("reschedules when it answers with a reschedule", async () => {
      const { host, evaluateRetryPolicy } = makeHost({
        settings: { policy: ref },
        shouldRetry: false,
      });
      evaluateRetryPolicy.mockResolvedValue(
        RetryDecision.reschedule({ delay: 30, maxReschedules: 4 }),
      );

      expect(await handleFailure(host, new Error("busy"))).toEqual({
        type: "RescheduleTask",
        state: "up_for_reschedule",
        reschedule_date: new Date(NOW.getTime() + 30_000).toISOString(),
        end_date: NOW.toISOString(),
      });
    });

    it("reads as in the ADR's example when a rule policy decided nothing before it", async () => {
      const policy = RetryPolicy.chain(
        RetryPolicy.rules(RetryRule.on(BusyError, RetryDecision.retry())),
        ref,
      );
      const { host, evaluateRetryPolicy } = makeHost({ settings: { policy } });
      evaluateRetryPolicy.mockResolvedValue(RetryDecision.fail("schema mismatch, not transient"));

      expect(await handleFailure(host, new Error("schema mismatch"))).toMatchObject({
        type: "TaskState",
        retry_reason:
          "LLMRetryPolicy: schema mismatch, not transient (after RetryRules: no decision)",
      });
    });

    it("is not asked when a policy before it decides", async () => {
      const policy = RetryPolicy.chain(
        RetryPolicy.rules(RetryRule.on(RateLimitError, RetryDecision.retry({ reason: "sdk" }))),
        ref,
      );
      const { host, evaluateRetryPolicy } = makeHost({ settings: { policy } });

      expect(await handleFailure(host, new RateLimitError("429"))).toMatchObject({
        retry_reason: "RetryRules: sdk",
      });
      expect(evaluateRetryPolicy).not.toHaveBeenCalled();
    });

    it("is not asked for a FailTaskError or when retry is false", async () => {
      const { host, evaluateRetryPolicy } = makeHost({ settings: { policy: ref } });

      await handleFailure(host, new FailTaskError("REGION is not set"));
      await handleFailure(host, new Error("x"), { retry: false });

      expect(evaluateRetryPolicy).not.toHaveBeenCalled();
    });

    it("sends the type of a value that is not an Error", async () => {
      const { host, evaluateRetryPolicy } = makeHost({ settings: { policy: ref } });

      await handleFailure(host, "boom");

      expect(evaluateRetryPolicy).toHaveBeenCalledExactlyOnceWith(
        expect.anything(),
        expect.objectContaining({ errorTypes: ["string"], message: "boom" }),
      );
    });

    it("is asked once for each reference of a chain, whatever the one before says", async () => {
      const other = retryPolicyRef("my_policies.Other");
      const { host, evaluateRetryPolicy } = makeHost({
        settings: { policy: RetryPolicy.chain(ref, other) },
      });

      await handleFailure(host, new Error("x"));

      expect(evaluateRetryPolicy).toHaveBeenCalledTimes(2);
    });

    it("takes the standard logic when the request fails, and logs it", async () => {
      const policy = RetryPolicy.chain(retryPolicyRef("my_policies.Classifier"));
      const { host, logs, evaluateRetryPolicy } = makeHost({ settings: { policy } });
      evaluateRetryPolicy.mockRejectedValue(new Error("no sidecar"));

      expect(await handleFailure(host, new Error("x"))).toEqual({
        type: "RetryTask",
        end_date: NOW.toISOString(),
        error: "x",
      });
      expect(logs.warning).toHaveBeenCalledWith("Python retry policy request failed", {
        policy: "Classifier",
        error: "no sidecar",
      });
    });

    it("keeps going down a chain after a failed request", async () => {
      const policy = RetryPolicy.chain(ref, () => RetryDecision.retry({ reason: "fallback" }));
      const { host, evaluateRetryPolicy } = makeHost({ settings: { policy } });
      evaluateRetryPolicy.mockRejectedValue(new Error("down"));

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        type: "RetryTask",
        retry_reason:
          "RetryPolicyFunc: fallback (after LLMRetryPolicy: retry policy request failed)",
      });
    });

    it("takes the standard logic when there is no client to ask", async () => {
      const { host } = makeHost({ settings: { policy: ref } });

      expect(await handleFailure({ ...host, client: undefined }, new Error("x"))).toEqual({
        type: "RetryTask",
        end_date: NOW.toISOString(),
        error: "x",
      });
    });
  });

  describe("the error of the message", () => {
    it("is the text of a thrown value that is not an Error", async () => {
      const { host } = makeHost({ shouldRetry: false });

      expect(await handleFailure(host, "plain string")).toMatchObject({ error: "plain string" });
    });

    it("has a lone surrogate replaced, which the supervisor could not decode", async () => {
      const { host } = makeHost({ shouldRetry: false });

      expect(await handleFailure(host, new Error("bad \ud800 text"))).toMatchObject({
        error: "bad \ufffd text",
      });
    });

    it("is left off a reschedule, which is no failure", async () => {
      const policy: RetryPolicyFn = () => RetryDecision.reschedule({ delay: 3, maxReschedules: 5 });
      const { host } = makeHost({ settings: { policy } });

      const outcome = await handleFailure(host, new Error("busy"));

      expect(outcome).toMatchObject({ type: "RescheduleTask" });
      expect(outcome).not.toHaveProperty("error");
    });
  });

  describe("a reschedule decision", () => {
    const reschedule = (options: Parameters<typeof RetryDecision.reschedule>[0]): RetryPolicyFn => {
      return () => RetryDecision.reschedule(options);
    };

    it("runs the task again at now plus the delay, using no retry", async () => {
      const { host } = makeHost({
        settings: { policy: reschedule({ delay: 3, maxReschedules: 5 }) },
        shouldRetry: false,
      });

      expect(await handleFailure(host, new BusyError("no capacity"))).toEqual({
        type: "RescheduleTask",
        state: "up_for_reschedule",
        reschedule_date: new Date(NOW.getTime() + 3000).toISOString(),
        end_date: NOW.toISOString(),
      });
    });

    it("takes the delay from the task's retryDelay, then from the configured default", async () => {
      const decision = reschedule({ maxReschedules: 5 });
      const own = makeHost({ settings: { policy: decision, retryDelay: 11 } });
      const configured = makeHost({ settings: { policy: decision } });
      vi.stubEnv("AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY", "7");

      expect(await handleFailure(own.host, new Error("x"))).toMatchObject({
        reschedule_date: new Date(NOW.getTime() + 11_000).toISOString(),
      });
      expect(await handleFailure(configured.host, new Error("x"))).toMatchObject({
        reschedule_date: new Date(NOW.getTime() + 7000).toISOString(),
      });
    });

    it("falls back to 300 seconds when nothing configures the retry delay", async () => {
      const { host } = makeHost({ settings: { policy: reschedule({ maxReschedules: 5 }) } });

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        reschedule_date: new Date(NOW.getTime() + 300_000).toISOString(),
      });
    });

    it("stops at max_reschedules, counting the reschedules the run context reports", async () => {
      const { host } = makeHost({
        settings: { policy: reschedule({ maxReschedules: 2, reason: "still busy" }) },
        rescheduleCount: 2,
      });

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        type: "RetryTask",
        retry_reason: "Reschedule limit reached (max_reschedules=2): still busy",
      });
    });

    it("reads the first reschedule date from the run context", async () => {
      const { host, getTaskRescheduleStartDate } = makeHost({
        settings: { policy: reschedule({ rescheduleTimeout: 600 }) },
        rescheduleCount: 1,
        firstRescheduleStart: new Date(NOW.getTime() - 601_000).toISOString(),
      });

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        retry_reason: "Reschedule limit reached (reschedule_timeout=0:10:00)",
      });
      expect(getTaskRescheduleStartDate).not.toHaveBeenCalled();
    });

    it("asks the supervisor for the first date of try max_tries - retries + 1 otherwise", async () => {
      const { host, getTaskRescheduleStartDate } = makeHost({
        settings: { policy: reschedule({ rescheduleTimeout: 600 }), retries: 2 },
        maxTries: 4,
        rescheduleCount: 1,
      });
      getTaskRescheduleStartDate.mockResolvedValue(new Date(NOW.getTime() - 700_000));

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        type: "RetryTask",
        retry_reason: "Reschedule limit reached (reschedule_timeout=0:10:00)",
      });
      expect(getTaskRescheduleStartDate).toHaveBeenCalledExactlyOnceWith(3);
    });

    it("counts the retries from the configured default when the task sets none", async () => {
      vi.stubEnv("AIRFLOW__CORE__DEFAULT_TASK_RETRIES", "2");
      const { host, getTaskRescheduleStartDate } = makeHost({
        settings: { policy: reschedule({ rescheduleTimeout: 600 }) },
        maxTries: 2,
        rescheduleCount: 1,
      });

      await handleFailure(host, new Error("x"));

      expect(getTaskRescheduleStartDate).toHaveBeenCalledExactlyOnceWith(1);
    });
  });
});

describe("retrySettingsOf", () => {
  const noop = async () => undefined;
  const dagPolicy = RetryPolicy.rules(RetryRule.otherwise(RetryDecision.fail("dag")));
  const taskPolicy = RetryPolicy.rules(RetryRule.otherwise(RetryDecision.fail("task")));

  it("has none for a task of a Python Dag, which the bundle holds no Dag for", () => {
    expect(retrySettingsOf(undefined, "t")).toBeUndefined();
  });

  it("holds the policy of the task, its retries and its retry delay", () => {
    const dag = new Dag("d", { retryPolicy: dagPolicy });
    dag.task("own", noop, { retryPolicy: taskPolicy, retries: 3, retryDelay: 20 })();
    dag.task("inherits", noop)();
    dag.task("opted_out", noop, { retryPolicy: RetryPolicy.none(), retries: 1 })();

    expect(retrySettingsOf(dag, "own")).toEqual({ policy: taskPolicy, retries: 3, retryDelay: 20 });
    expect(retrySettingsOf(dag, "inherits")).toEqual({ policy: dagPolicy });
    expect(retrySettingsOf(dag, "opted_out")).toEqual({ retries: 1 });
  });

  it("has no settings to give for a task the Dag does not have", () => {
    const dag = new Dag("d");
    dag.task("a", noop)();

    expect(retrySettingsOf(dag, "missing")).toEqual({});
  });
});
