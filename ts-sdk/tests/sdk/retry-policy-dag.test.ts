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

import { describe, expect, expectTypeOf, it } from "vitest";

import { serializeDag } from "../../src/coordinator/serde.js";
import { brand } from "../../src/sdk/brand.js";
import { BaseOperator } from "../../src/sdk/base-operator.js";
import {
  Dag,
  finalizeDag,
  getDagTaskRecords,
  getEffectiveRetryPolicy,
  type DagSpec,
  type TaskSpec,
} from "../../src/sdk/dag.js";
import { defineProviderOperator } from "../../src/sdk/operator-task.js";
import { retryPolicyRef } from "../../src/sdk/python.js";
import {
  RetryDecision,
  RetryPolicy,
  RetryRule,
  type NoRetryPolicy,
  type RetryPolicyFn,
} from "../../src/sdk/retry.js";

type Json = Record<string, unknown>;

const fn: RetryPolicyFn = () => RetryDecision.retry({ delay: 5 });
const rules = RetryPolicy.rules(RetryRule.on(Error, RetryDecision.fail("no")));
const chain = RetryPolicy.chain(fn, rules);
const ref = retryPolicyRef("my_policies.orders_classifier", { limit: 3 });

const noop = async () => undefined;

function serialize(dag: Dag): Map<string, Json> {
  finalizeDag(dag);
  const tasks = (serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Json)["tasks"] as {
    __var: Json;
  }[];
  return new Map(tasks.map(({ __var }) => [__var["task_id"] as string, __var]));
}

class Ping extends BaseOperator<{ host: string }, string> {
  execute({ host }: { host: string }): string {
    return host;
  }
}
const PingOperator = defineProviderOperator<{ host: string }, string>(
  {
    module: "airflow.providers.ts.net.operators.ping",
    className: "PingOperator",
    params: { host: { name: "host", required: true } },
    templateFields: ["host"],
  },
  Ping,
);
const S3Operator = defineProviderOperator<{ key: string }>({
  module: "airflow.providers.amazon.aws.operators.s3",
  className: "S3Operator",
  params: { key: { name: "key", required: true } },
  templateFields: ["key"],
});

describe("a Dag's retryPolicy", () => {
  it.each([
    ["a function", fn],
    ["a rule policy", rules],
    ["a chain", chain],
    ["a Python reference", ref],
  ])("takes %s, which the spec keeps as it is", (_name, policy) => {
    const dag = new Dag("d", { retryPolicy: policy });

    expect(dag.spec.retryPolicy).toBe(policy);
  });

  it("does not take none, at compile time or at run time", () => {
    // @ts-expect-error a NoRetryPolicy is not a RetryPolicy.
    const spec: DagSpec = { retryPolicy: RetryPolicy.none() };

    expect(() => new Dag("d", spec)).toThrow(
      'retryPolicy in the spec for Dag "d" cannot be RetryPolicy.none(), which is accepted only on a task',
    );
  });

  it.each([
    ["a string", "retry"],
    ["null", null],
    ["a decision", RetryDecision.retry()],
    ["a rule", RetryRule.otherwise(RetryDecision.default())],
    ["a number", 3],
  ])("rejects %s", (_name, value) => {
    expect(() => new Dag("d", { retryPolicy: value as unknown as RetryPolicyFn })).toThrow(
      'retryPolicy in the spec for Dag "d" must be a function, RetryPolicy.rules(...)',
    );
  });

  it("names a second copy of the package", () => {
    const stray = Object.create(null) as RetryPolicyFn;
    brand(stray, "RulesPolicy");

    expect(() => new Dag("d", { retryPolicy: stray })).toThrow(
      "comes from a different copy of @apache-airflow/ts-sdk",
    );
  });

  it("is left unset by undefined", () => {
    const dag = new Dag("d", { retryPolicy: undefined });
    dag.task("a", noop)();

    expect(getEffectiveRetryPolicy(dag, "a")).toBeUndefined();
  });
});

describe("a task's retryPolicy", () => {
  it.each([
    ["a function", fn],
    ["a rule policy", rules],
    ["a chain", chain],
    ["a Python reference", ref],
    ["none", RetryPolicy.none()],
  ])("takes %s, which the record keeps as it is", (_name, policy) => {
    const dag = new Dag("d");
    dag.task("a", noop, { retryPolicy: policy })();

    expect(getDagTaskRecords(dag).get("a")?.spec.retryPolicy).toBe(policy);
  });

  it("rejects what is not a policy, and names the task", () => {
    const dag = new Dag("d");

    expect(() => dag.task("a", noop, { retryPolicy: "retry" as unknown as RetryPolicyFn })).toThrow(
      'retryPolicy in the spec for Dag "d" task "a" must be a function',
    );
  });

  it("is not set by the generated flag", () => {
    const dag = new Dag("d");

    expect(() => dag.task("a", noop, { hasRetryPolicy: true } as unknown as TaskSpec)).toThrow(
      'Unknown option "hasRetryPolicy" in the spec for Dag "d" task "a"',
    );
    expectTypeOf<"hasRetryPolicy">().not.toMatchTypeOf<keyof TaskSpec>();
    expectTypeOf<TaskSpec["retryPolicy"]>().toEqualTypeOf<
      RetryPolicy | NoRetryPolicy | undefined
    >();
    expectTypeOf<DagSpec["retryPolicy"]>().toEqualTypeOf<RetryPolicy | undefined>();
  });

  it("is frozen with the rest of the spec without being copied", () => {
    const dag = new Dag("d");
    dag.task("a", noop, { retries: 2, retryPolicy: rules })();

    const { spec } = getDagTaskRecords(dag).get("a")!;

    expect(Object.isFrozen(spec)).toBe(true);
    expect(spec.retryPolicy).toBe(rules);
    expect(spec.retries).toBe(2);
  });
});

describe("getEffectiveRetryPolicy", () => {
  it("uses the Dag's policy for a task that sets none", () => {
    const dag = new Dag("d", { retryPolicy: chain });
    dag.task("a", noop)();

    expect(getEffectiveRetryPolicy(dag, "a")).toBe(chain);
  });

  it("lets a task's own policy replace the Dag's, without merging", () => {
    const dag = new Dag("d", { retryPolicy: chain });
    dag.task("a", noop, { retryPolicy: fn })();

    expect(getEffectiveRetryPolicy(dag, "a")).toBe(fn);
  });

  it("lets a task opt out with none", () => {
    const dag = new Dag("d", { retryPolicy: chain });
    dag.task("a", noop, { retryPolicy: RetryPolicy.none() })();

    expect(getEffectiveRetryPolicy(dag, "a")).toBeUndefined();
  });

  it("is undefined for a task with no policy anywhere, and for a task that does not exist", () => {
    const dag = new Dag("d");
    dag.task("a", noop)();

    expect(getEffectiveRetryPolicy(dag, "a")).toBeUndefined();
    expect(getEffectiveRetryPolicy(dag, "missing")).toBeUndefined();
  });

  it("reaches tasks declared in a group, as a setup or teardown, and as a sensor", () => {
    const dag = new Dag("d", { retryPolicy: fn });
    const group = dag.taskGroup("g");
    group.task("inner", noop)();
    dag.setup("prepare", noop)();
    dag.teardown("cleanup", noop, { retryPolicy: rules })();
    dag.sensor("wait", () => false, { retryPolicy: chain })();

    expect(getEffectiveRetryPolicy(dag, "g.inner")).toBe(fn);
    expect(getEffectiveRetryPolicy(dag, "prepare")).toBe(fn);
    expect(getEffectiveRetryPolicy(dag, "cleanup")).toBe(rules);
    expect(getEffectiveRetryPolicy(dag, "wait")).toBe(chain);
  });

  it("reaches the task of a condition and of a switch", () => {
    const dag = new Dag("d", { retryPolicy: fn });
    const left = dag.task("left", noop)();
    const right = dag.task("right", noop)();
    dag.if(async () => true, undefined, { taskId: "is_ready", retryPolicy: rules }).then(left);
    dag
      .switch(async () => left, undefined, { taskId: "pick" })
      .case(left)
      .case(right);

    expect(getEffectiveRetryPolicy(dag, "is_ready")).toBe(rules);
    expect(getEffectiveRetryPolicy(dag, "pick")).toBe(fn);
  });

  it("reaches the gate of a loop", () => {
    const dag = new Dag("d", { retryPolicy: fn });
    const poll = dag.taskGroup("poll");
    poll.task("check", async () => true)();
    poll.loop({ maxIterations: 3, retryPolicy: rules });
    const other = dag.taskGroup("other");
    other.task("check", async () => true)();
    other.loop({ maxIterations: 3 });
    finalizeDag(dag);

    expect(getEffectiveRetryPolicy(dag, "poll.__loop_gate")).toBe(rules);
    expect(getEffectiveRetryPolicy(dag, "other.__loop_gate")).toBe(fn);
  });

  it("does not apply to a task that a Python worker runs", () => {
    const dag = new Dag("d", { retryPolicy: fn });
    dag.task("copy", S3Operator({ key: "k" }))();
    dag.task("ping", PingOperator({ host: "h" }))();

    expect(getEffectiveRetryPolicy(dag, "copy")).toBeUndefined();
    expect(getEffectiveRetryPolicy(dag, "ping")).toBe(fn);
    expect(() => dag.task("again", S3Operator({ key: "k" }), { retryPolicy: rules })).toThrow(
      "is a S3Operator task, which does not apply retryPolicy",
    );
    expect(() =>
      dag.task("ping_again", PingOperator({ host: "h" }), { retryPolicy: rules })(),
    ).not.toThrow();
  });
});

describe("the serialized task", () => {
  it("writes has_retry_policy on each task that ends up with a policy, and nowhere else", () => {
    const dag = new Dag("d", { retryPolicy: fn });
    dag.task("inherits", noop)();
    dag.task("own", noop, { retryPolicy: ref })();
    dag.task("opted_out", noop, { retryPolicy: RetryPolicy.none() })();
    dag.task("copy", S3Operator({ key: "k" }))();

    const tasks = serialize(dag);

    expect(tasks.get("inherits")?.["has_retry_policy"]).toBe(true);
    expect(tasks.get("own")?.["has_retry_policy"]).toBe(true);
    expect(tasks.get("opted_out")).not.toHaveProperty("has_retry_policy");
    expect(tasks.get("copy")).not.toHaveProperty("has_retry_policy");
  });

  it("leaves the flag out when no policy is set, and writes no policy object", () => {
    const dag = new Dag("d");
    dag.task("plain", noop, { retries: 2 })();

    const task = serialize(dag).get("plain")!;

    expect(task).not.toHaveProperty("has_retry_policy");
    expect(task).not.toHaveProperty("retry_policy");
    expect(task["retries"]).toBe(2);
  });

  it("writes the flag in partial_kwargs for a mapped task, as Python does", () => {
    const dag = new Dag("d", { retryPolicy: fn });
    const produce = dag.task("produce", async () => [1, 2])();
    const double = dag.task("double", async ({ n }: { n: number }) => n * 2);
    double.expand({ n: produce });
    dag
      .task("plain_mapped", async ({ n }: { n: number }) => n, {
        retryPolicy: RetryPolicy.none(),
      })
      .expand({ n: produce });

    const tasks = serialize(dag);

    expect(tasks.get("double")).not.toHaveProperty("has_retry_policy");
    expect(tasks.get("double")?.["partial_kwargs"]).toMatchObject({ has_retry_policy: true });
    expect(tasks.get("plain_mapped")?.["partial_kwargs"]).not.toHaveProperty("has_retry_policy");
  });

  it("writes the flag on the gate of a loop", () => {
    const dag = new Dag("d", { retryPolicy: fn });
    const poll = dag.taskGroup("poll");
    poll.task("check", async () => true)();
    poll.loop({ maxIterations: 2 });

    const tasks = serialize(dag);

    expect(tasks.get("poll.__loop_gate")?.["has_retry_policy"]).toBe(true);
  });
});
