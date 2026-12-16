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

import { serializeDag } from "../../src/coordinator/serde.js";
import type { CallbackContext } from "../../src/sdk/callbacks.js";
import { Dag } from "../../src/sdk/dag.js";
import * as deadlines from "../../src/sdk/deadlines.js";
import { asyncCallbackRef, callbackRef, deadlineReferenceRef } from "../../src/sdk/python.js";

interface Entry {
  supported: boolean;
  since?: string;
  sdk_version?: string;
}

const manifest = parse(
  readFileSync(fileURLToPath(new URL("../../capabilities.yaml", import.meta.url)), "utf8"),
) as { capabilities: Record<string, Entry | Record<string, Entry>> };

const packageJson = JSON.parse(
  readFileSync(fileURLToPath(new URL("../../package.json", import.meta.url)), "utf8"),
) as { exports: Record<string, unknown> };

const SINCE = { supported: true, since: "3.5.0", sdk_version: "1.1.0" };

function hook(_ctx: CallbackContext): void {}
function escalate(_ctx: CallbackContext): void {}

describe("the callback capabilities", () => {
  it("mark callbacks, deadline alerts and listeners as supported since 3.5.0", () => {
    const { capabilities } = manifest;

    expect(capabilities["dag-callbacks"]).toMatchObject(SINCE);
    expect(capabilities["deadline-alerts"]).toMatchObject(SINCE);
    expect(capabilities["listeners"]).toMatchObject(SINCE);
    expect(capabilities["task-callbacks"]).toMatchObject({ "dag-definition": SINCE });
  });

  it("keep the task callbacks of a stub TaskHandler unsupported", () => {
    expect(manifest.capabilities["task-callbacks"]).toMatchObject({
      "stub-task-handler": { supported: false },
    });
  });

  it("rest on the subpaths that the package exports", () => {
    expect(packageJson.exports).toHaveProperty(["./deadlines"]);
    expect(packageJson.exports).toHaveProperty(["./python"]);
  });

  it("rest on a Dag that sets every callback and every kind of deadline alert", () => {
    const dag = new Dag("callback_capabilities", {
      queue: "typescript",
      onSuccessCallback: [hook, callbackRef("my_plugin.alerts.notify", { channel: "#ops" })],
      onFailureCallback: hook,
      deadline: [
        { reference: deadlines.dagRunQueuedAt(), interval: 3600, callback: escalate },
        {
          reference: deadlines.dagRunLogicalDate(),
          interval: 7200,
          callback: callbackRef("my_plugin.alerts.page", {}, { executor: "CeleryExecutor" }),
        },
        {
          reference: deadlines.fixedDatetime("2026-12-31T00:00:00+01:00"),
          interval: 0,
          callback: asyncCallbackRef("my_plugin.alerts.slack", { channel: "#ops" }),
        },
        { reference: deadlines.averageRuntime({ maxRuns: 10 }), interval: 600, callback: escalate },
        {
          reference: deadlineReferenceRef("my_plugin.deadlines.Landed", { batch: "eu" }),
          interval: 60,
          callback: escalate,
        },
      ],
    });
    dag.task("load", async () => 1, {
      onExecuteCallback: hook,
      onSuccessCallback: hook,
      onFailureCallback: hook,
      onRetryCallback: hook,
      onSkippedCallback: hook,
    })();

    const serialized = serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Record<
      string,
      unknown
    >;
    const tasks = serialized["tasks"] as { __var: Record<string, unknown> }[];

    expect(serialized).toMatchObject({
      has_on_success_callback: true,
      has_on_failure_callback: true,
    });
    expect(serialized["deadline"]).toHaveLength(5);
    expect(tasks[0]!.__var).toMatchObject({
      has_on_execute_callback: true,
      has_on_success_callback: true,
      has_on_failure_callback: true,
      has_on_retry_callback: true,
      has_on_skipped_callback: true,
    });
  });
});

describe("what the guide lists as unsupported", () => {
  it("has no task email fields", () => {
    expect(() => new Dag("d").task("t", async () => 1, { emailOnFailure: true } as never)).toThrow(
      'Unknown option "emailOnFailure"',
    );
    expect(() => new Dag("d").task("t", async () => 1, { emailOnRetry: true } as never)).toThrow(
      'Unknown option "emailOnRetry"',
    );
  });

  it("takes an asyncCallbackRef only as the callback of a deadline alert", () => {
    expect(() =>
      new Dag("d").task("t", async () => 1, {
        onFailureCallback: asyncCallbackRef("my_plugin.alerts.slack") as never,
      }),
    ).toThrow("which only a deadline alert takes");
  });

  it("takes the interval of a deadline alert as a number of seconds", () => {
    const interval = { kind: "variable", key: "sla_seconds" } as never;

    expect(
      () =>
        new Dag("d", {
          queue: "typescript",
          deadline: [{ reference: deadlines.dagRunQueuedAt(), interval, callback: escalate }],
        }),
    ).toThrow("must be a finite number of seconds");
  });
});
