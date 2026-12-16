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

import { describe, expect, it } from "vitest";

import { serializeDag } from "../../src/coordinator/serde.js";
import type { CallbackContext } from "../../src/sdk/callbacks.js";
import { Dag, type DagSpec, type TaskSpec } from "../../src/sdk/dag.js";
import * as deadlines from "../../src/sdk/deadlines.js";
import { asyncCallbackRef, callbackRef, deadlineReferenceRef } from "../../src/sdk/python.js";

type Json = Record<string, unknown>;

function notifyTeam(_ctx: CallbackContext): void {}
function page(_ctx: CallbackContext): void {}
function escalate(_ctx: CallbackContext): void {}

const notify = (channel: string) => callbackRef("my_plugin.alerts.notify", { channel });

function serialize(dag: Dag): Json {
  return serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Json;
}

function dagWith(spec: DagSpec, tasks: Record<string, TaskSpec> = { t: {} }): Json {
  const dag = new Dag("d", spec);
  for (const [taskId, taskSpec] of Object.entries(tasks)) {
    dag.task(taskId, async () => undefined, taskSpec)();
  }
  return serialize(dag);
}

function taskVars(serialized: Json): Map<string, Json> {
  const tasks = serialized["tasks"] as { __var: Json }[];
  return new Map(tasks.map(({ __var }) => [__var["task_id"] as string, __var]));
}

describe("the callbacks of a task", () => {
  it("writes a flag for a type with a function, and no callback_defs for it", () => {
    const task = taskVars(
      dagWith({}, { t: { onExecuteCallback: page, onFailureCallback: [page] } }),
    ).get("t")!;

    expect(task).toMatchObject({ has_on_execute_callback: true, has_on_failure_callback: true });
    expect(task).not.toHaveProperty("callback_defs");
    expect(task).not.toHaveProperty("has_on_success_callback");
  });

  it("writes the Python callbacks by type, in the order they were written", () => {
    const task = taskVars(
      dagWith(
        {},
        {
          t: {
            onFailureCallback: [notify("a"), page, notify("b")],
            onRetryCallback: callbackRef("my_plugin.alerts.retry"),
          },
        },
      ),
    ).get("t")!;

    expect(task).toMatchObject({ has_on_failure_callback: true, has_on_retry_callback: true });
    expect(task["callback_defs"]).toEqual({
      on_failure_callback: [
        { kind: "python_sync", path: "my_plugin.alerts.notify", kwargs: { channel: "a" } },
        { kind: "python_sync", path: "my_plugin.alerts.notify", kwargs: { channel: "b" } },
      ],
      on_retry_callback: [{ kind: "python_sync", path: "my_plugin.alerts.retry", kwargs: {} }],
    });
  });

  it("writes nothing for no callback or an empty list", () => {
    const task = taskVars(dagWith({}, { t: { onFailureCallback: [] } })).get("t")!;

    expect(task).not.toHaveProperty("has_on_failure_callback");
    expect(task).not.toHaveProperty("callback_defs");
  });

  it("keeps the flags and the Python callbacks of a mapped task in its partial arguments", () => {
    const dag = new Dag("d");
    dag
      .task("load", async (_: { item: number }) => undefined, {
        onFailureCallback: [page, notify("a")],
      })
      .expand({ item: [1, 2] });
    const task = taskVars(serialize(dag)).get("load")!;
    const partial = task["partial_kwargs"] as Json;

    expect(partial).toMatchObject({
      has_on_failure_callback: true,
      callback_defs: {
        on_failure_callback: [
          { kind: "python_sync", path: "my_plugin.alerts.notify", kwargs: { channel: "a" } },
        ],
      },
    });
    expect(task).not.toHaveProperty("has_on_failure_callback");
    expect(task).not.toHaveProperty("callback_defs");
  });
});

describe("the callbacks of a Dag", () => {
  it("writes the flags and the Python callbacks of the Dag", () => {
    const dag = dagWith({
      queue: "typescript",
      onSuccessCallback: [notifyTeam, notify("#ops")],
      onFailureCallback: page,
    });

    expect(dag).toMatchObject({ has_on_success_callback: true, has_on_failure_callback: true });
    expect(dag["callback_defs"]).toEqual({
      on_success_callback: [
        { kind: "python_sync", path: "my_plugin.alerts.notify", kwargs: { channel: "#ops" } },
      ],
    });
  });

  it("writes nothing for a Dag with no callback", () => {
    const dag = dagWith({ queue: "typescript" });

    for (const key of [
      "has_on_success_callback",
      "has_on_failure_callback",
      "callback_defs",
      "callback_queue",
      "callback_executor",
    ]) {
      expect(dag).not.toHaveProperty(key);
    }
    expect(dag["deadline"]).toBeNull();
  });

  describe("the queue and executor of its functions", () => {
    it("falls back to the Dag's queue and executor", () => {
      expect(
        dagWith({ queue: "typescript", executor: "CeleryExecutor", onFailureCallback: page }),
      ).toMatchObject({
        callback_queue: "typescript",
        callback_executor: "CeleryExecutor",
      });
    });

    it("takes callbackQueue and callbackExecutor over them", () => {
      expect(
        dagWith({
          queue: "typescript",
          executor: "CeleryExecutor",
          callbackQueue: "callbacks",
          callbackExecutor: "LocalExecutor",
          onFailureCallback: page,
        }),
      ).toMatchObject({ callback_queue: "callbacks", callback_executor: "LocalExecutor" });
    });

    it("leaves the executor out when nothing sets it", () => {
      const dag = dagWith({ queue: "typescript", onFailureCallback: page });

      expect(dag["callback_queue"]).toBe("typescript");
      expect(dag).not.toHaveProperty("callback_executor");
    });

    it("is written for a task callback function too, for a task that never started", () => {
      expect(dagWith({ queue: "typescript" }, { t: { onFailureCallback: page } })).toMatchObject({
        callback_queue: "typescript",
      });
    });

    it("is left out when only Python callbacks and deadline functions exist", () => {
      const dag = dagWith({
        queue: "typescript",
        onFailureCallback: notify("a"),
        deadline: [{ reference: deadlines.dagRunQueuedAt(), interval: 1, callback: escalate }],
      });

      expect(dag).not.toHaveProperty("callback_queue");
    });
  });
});

describe("the executor of a Dag", () => {
  it("is copied into each task that sets none", () => {
    const tasks = taskVars(
      dagWith({ executor: "CeleryExecutor" }, { a: {}, b: { executor: "KubernetesExecutor" } }),
    );

    expect(tasks.get("a")).toMatchObject({ executor: "CeleryExecutor" });
    expect(tasks.get("b")).toMatchObject({ executor: "KubernetesExecutor" });
  });

  it("is not a serialized Dag field", () => {
    expect(dagWith({ executor: "CeleryExecutor" })).not.toHaveProperty("executor");
  });
});

describe("the deadline alerts of a Dag", () => {
  const spec = (...alerts: DagSpec["deadline"] & unknown[]): DagSpec => ({
    queue: "typescript",
    deadline: alerts,
  });

  it("writes a function as an SDK function with the Dag's queue", () => {
    const dag = dagWith({
      ...spec({
        name: "sla",
        reference: deadlines.dagRunQueuedAt(),
        interval: 3600,
        callback: escalate,
      }),
      executor: "CeleryExecutor",
    });

    expect(dag["deadline"]).toEqual([
      {
        name: "sla",
        reference: { kind: "dag_run_queued_at" },
        interval: 3600,
        callback: {
          kind: "sdk_function",
          path: "escalate",
          queue: "typescript",
          executor: "CeleryExecutor",
        },
      },
    ]);
  });

  it("gives a function the alert's own queue and executor, and not the Dag's executor", () => {
    const dag = dagWith({
      ...spec(
        { reference: deadlines.dagRunQueuedAt(), interval: 1, callback: escalate, queue: "fast" },
        {
          reference: deadlines.dagRunQueuedAt(),
          interval: 1,
          callback: page,
          queue: "fast",
          executor: "LocalExecutor",
        },
      ),
      executor: "CeleryExecutor",
    });
    const alerts = dag["deadline"] as { callback: Json }[];

    expect(alerts[0]!.callback).toEqual({ kind: "sdk_function", path: "escalate", queue: "fast" });
    expect(alerts[1]!.callback).toEqual({
      kind: "sdk_function",
      path: "page",
      queue: "fast",
      executor: "LocalExecutor",
    });
  });

  it("takes the Dag's callbackQueue for a function without its own", () => {
    const dag = dagWith({
      callbackQueue: "callbacks",
      deadline: [{ reference: deadlines.dagRunLogicalDate(), interval: 0, callback: escalate }],
    });

    expect((dag["deadline"] as { callback: Json }[])[0]!.callback).toEqual({
      kind: "sdk_function",
      path: "escalate",
      queue: "callbacks",
    });
  });

  it("writes a Python callback with its executor, and an async one with its queue", () => {
    const dag = dagWith(
      spec(
        {
          reference: deadlines.dagRunLogicalDate(),
          interval: 7200,
          callback: callbackRef(
            "my_plugin.alerts.page",
            { team: "ops" },
            { executor: "CeleryExecutor" },
          ),
        },
        {
          reference: deadlines.dagRunLogicalDate(),
          interval: 0,
          callback: asyncCallbackRef(
            "my_plugin.alerts.slack",
            { channel: "#ops" },
            { queue: "fast" },
          ),
        },
        {
          reference: deadlines.dagRunLogicalDate(),
          interval: 0,
          callback: asyncCallbackRef("my_plugin.alerts.slack"),
        },
      ),
    );

    expect((dag["deadline"] as { callback: Json }[]).map((alert) => alert.callback)).toEqual([
      {
        kind: "python_sync",
        path: "my_plugin.alerts.page",
        kwargs: { team: "ops" },
        executor: "CeleryExecutor",
      },
      {
        kind: "python_async",
        path: "my_plugin.alerts.slack",
        kwargs: { channel: "#ops" },
        queue: "fast",
      },
      { kind: "python_async", path: "my_plugin.alerts.slack", kwargs: {} },
    ]);
  });

  it("writes every kind of reference", () => {
    const references = [
      deadlines.dagRunLogicalDate(),
      deadlines.dagRunQueuedAt(),
      deadlines.fixedDatetime("2026-12-31T00:00:00+01:00"),
      deadlines.averageRuntime({ maxRuns: 10, minRuns: 3 }),
      deadlines.averageRuntime(),
      deadlineReferenceRef("my_plugin.deadlines.Landed", { batch: "eu" }),
    ];
    const dag = dagWith({
      deadline: references.map((reference) => ({
        reference,
        interval: 60,
        callback: callbackRef("my_plugin.alerts.page"),
      })),
    });

    expect((dag["deadline"] as { reference: Json }[]).map((alert) => alert.reference)).toEqual([
      { kind: "dag_run_logical_date" },
      { kind: "dag_run_queued_at" },
      { kind: "fixed_datetime", at: "2026-12-30T23:00:00.000+00:00" },
      { kind: "average_runtime", max_runs: 10, min_runs: 3 },
      { kind: "average_runtime" },
      { kind: "python", path: "my_plugin.deadlines.Landed", kwargs: { batch: "eu" } },
    ]);
  });

  it("writes no name for an alert with none", () => {
    const dag = dagWith(
      spec({ reference: deadlines.dagRunQueuedAt(), interval: 1, callback: escalate }),
    );

    expect((dag["deadline"] as Json[])[0]).not.toHaveProperty("name");
  });

  it("writes an empty list for a Dag with an empty list", () => {
    expect(dagWith({ deadline: [] })["deadline"]).toEqual([]);
  });
});
