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

// Retry policies on a Dag definition.
//
// `ts_retry_policy` sets one policy on the Dag, a chain of SDK rules and a Python policy, and each
// task shows one way it meets it: it inherits the chain, replaces it with its own policy, opts out
// with `RetryPolicy.none()`, or throws `FailTaskError` to skip the policy. The Python policy is in
// `plugins/ts_example_retry_policies.py`. Variables the tasks and the policy read and write:
// `retry_demo_flag`, `retry_demo_busy_count` and `retry_demo_secret_password`. The connection
// `pydanticai_default` is the model of `llm_policy`.
//
// `ts_retry_policy_stub` is a Python Dag whose stub tasks are TaskHandlers here. A stub TaskHandler
// takes no policy: `flaky` retries by its `retries` only, and `untyped_options` shows the
// constructor refusing a retry policy from untyped code.

import {
  Bundle,
  Dag,
  FailTaskError,
  getClient,
  getContext,
  RetryDecision,
  RetryPolicy,
  RetryRule,
  TaskHandler,
} from "@apache-airflow/ts-sdk";
import { retryPolicyRef } from "@apache-airflow/ts-sdk/python";

class RateLimitError extends Error {}
class AuthError extends Error {}
class UpstreamError extends Error {}
class ClusterBusyError extends Error {}

export const dag = new Dag("ts_retry_policy", {
  queue: "typescript",
  catchup: false,
  tags: ["typescript", "retry-policy"],
  retryPolicy: RetryPolicy.chain(
    RetryPolicy.rules(
      RetryRule.on(AuthError, RetryDecision.fail("bad credentials")),
      RetryRule.on(RateLimitError, RetryDecision.retry({ delay: 4, reason: "rate limited" })),
    ),
    retryPolicyRef("ts_example_retry_policies.StatusPolicy", { fail_when_flag: "off" }),
  ),
});

// Inherits the Dag's chain, where the first rule decides.
const flakyRules = dag.task(
  "flaky_rules",
  async () => {
    if (getContext().ti.tryNumber < 3) throw new RateLimitError("429 slow down");
    return "ok";
  },
  { retries: 2, retryDelay: 1 },
);

// The `fail` rule skips the remaining retries.
const authFail = dag.task(
  "auth_fail",
  async () => {
    throw new AuthError(`bad key ${await getClient().getVariable("retry_demo_secret_password")}`);
  },
  { retries: 3 },
);

// A function policy whose reason repeats the error text. The error holds a secret, which is masked.
const maskReason = dag.task(
  "mask_reason",
  async () => {
    throw new AuthError(`bad key ${await getClient().getVariable("retry_demo_secret_password")}`);
  },
  {
    retries: 1,
    retryPolicy: (error) =>
      RetryDecision.fail(`rejected: ${error instanceof Error ? error.message : String(error)}`),
  },
);

// A FailTaskError fails the task without asking its own policy.
const failFast = dag.task(
  "fail_fast",
  async () => {
    throw new FailTaskError("REGION is not set");
  },
  {
    retries: 3,
    retryPolicy: async () => {
      throw new Error("must not run");
    },
  },
);

// Reschedules twice, then runs through. A reschedule does not use a retry.
const busy = dag.task(
  "busy",
  async () => {
    const client = getClient();
    const count = Number((await client.getVariable("retry_demo_busy_count")) ?? "0");
    await client.setVariable("retry_demo_busy_count", String(count + 1));
    if (count < 2) throw new ClusterBusyError("no capacity");
    return count;
  },
  {
    retries: 1,
    retryPolicy: RetryPolicy.rules(
      RetryRule.on(ClusterBusyError, RetryDecision.reschedule({ delay: 3, maxReschedules: 5 })),
    ),
  },
);

// Reaches its reschedule bound, so the standard retry logic takes over.
const bounded = dag.task(
  "bounded",
  async () => {
    throw new ClusterBusyError("never frees up");
  },
  {
    retries: 1,
    retryDelay: 1,
    retryPolicy: RetryPolicy.rules(
      RetryRule.on(
        ClusterBusyError,
        RetryDecision.reschedule({ delay: 1, maxReschedules: 2, reason: "still busy" }),
      ),
    ),
  },
);

// Opts out of the Dag's chain, so only `retries` applies.
const optOut = dag.task(
  "opt_out",
  async () => {
    throw new RateLimitError("429");
  },
  { retries: 1, retryDelay: 1, retryPolicy: RetryPolicy.none() },
);

// No SDK rule matches, so the Python policy in the chain answers.
const pyPolicy = dag.task(
  "py_policy",
  async () => {
    if (getContext().ti.tryNumber < 2) throw new UpstreamError("503 upstream");
    return "ok";
  },
  { retries: 2, retryDelay: 1 },
);

// Its own Python policy, a model that reads the error. The model `test` answers without a network call.
const llmPolicy = dag.task(
  "llm_policy",
  async () => {
    throw new UpstreamError("schema mismatch");
  },
  {
    retries: 1,
    retryDelay: 1,
    retryPolicy: retryPolicyRef("airflow.providers.common.ai.policies.retry.LLMRetryPolicy", {
      llm_conn_id: "pydanticai_default",
      model_id: "test",
      timeout: 10,
    }),
  },
);

const summary = dag.task("summary", async () => "done", { triggerRule: "all_done" });

const done = summary();
const attempts = [
  flakyRules(),
  authFail(),
  maskReason(),
  failFast(),
  busy(),
  bounded(),
  optOut(),
  pyPolicy(),
  llmPolicy(),
];
for (const attempt of attempts) attempt.before(done);

const STUB_DAG = "ts_retry_policy_stub";
const bundle = new Bundle();
bundle.register(
  dag,
  new TaskHandler(STUB_DAG, "flaky", async () => {
    if (getContext().ti.tryNumber < 2) throw new RateLimitError("429 slow down");
    return "ok";
  }),
  new TaskHandler(STUB_DAG, "untyped_options", async () => {
    const Untyped = TaskHandler as unknown as new (...args: unknown[]) => unknown;
    try {
      new Untyped(STUB_DAG, "x", async () => 1, { retryPolicy: RetryPolicy.none() });
    } catch (error) {
      return error instanceof Error ? error.message : String(error);
    }
    return "accepted";
  }),
);
await bundle.serve();
