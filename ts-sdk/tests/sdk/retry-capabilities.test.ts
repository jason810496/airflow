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

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";
import { parse } from "yaml";

import { FailTaskError, RetryDecision, RetryPolicy, RetryRule } from "../../src/index.js";
import { Dag, getEffectiveRetryPolicy } from "../../src/sdk/dag.js";
import { retryPolicyRef } from "../../src/sdk/python.js";
import { retryPolicyKind } from "../../src/sdk/retry.js";

interface Entry {
  supported: boolean;
  since?: string;
  sdk_version?: string;
}

const manifest = parse(
  readFileSync(fileURLToPath(new URL("../../capabilities.yaml", import.meta.url)), "utf8"),
) as { capabilities: Record<string, Entry>; states: Record<string, Entry> };

const packageJson = JSON.parse(
  readFileSync(fileURLToPath(new URL("../../package.json", import.meta.url)), "utf8"),
) as { exports: Record<string, unknown> };

const SINCE = { supported: true, since: "3.5.0", sdk_version: "1.1.0" };

describe("the retry-policy capability", () => {
  it("is supported since 3.5.0, and so is the reschedule state a policy can cause", () => {
    expect(manifest.capabilities["retry-policy"]).toMatchObject(SINCE);
    expect(manifest.states["up_for_reschedule"]).toMatchObject(SINCE);
  });

  it("rests on the builders and the Python reference that the package exports", () => {
    expect(packageJson.exports).toHaveProperty(["./python"]);
    expect(new FailTaskError()).toBeInstanceOf(Error);
    expect(retryPolicyKind(RetryPolicy.rules(RetryRule.otherwise(RetryDecision.default())))).toBe(
      "rules",
    );
    expect(retryPolicyKind(RetryPolicy.chain(retryPolicyRef("my_policies.orders")))).toBe("chain");
    expect(retryPolicyKind(retryPolicyRef("my_policies.orders"))).toBe("python");
    expect(retryPolicyKind(RetryPolicy.none())).toBe("none");
  });

  it("rests on a reschedule decision that the runtime can report", () => {
    expect(RetryDecision.reschedule({ delay: 60, maxReschedules: 3 })).toMatchObject({
      action: "reschedule",
    });
  });

  it("rests on a Dag whose tasks take the Dag's policy and can opt out of it", () => {
    const dag = new Dag("retry_capabilities", { retryPolicy: () => RetryDecision.default() });
    dag.task("inherits", async () => 1)();
    dag.task("opts_out", async () => 1, { retryPolicy: RetryPolicy.none() })();

    expect(getEffectiveRetryPolicy(dag, "inherits")).toBeTypeOf("function");
    expect(getEffectiveRetryPolicy(dag, "opts_out")).toBeUndefined();
  });
});
