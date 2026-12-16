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

import type { CallbackContext } from "../../src/sdk/callbacks.js";
import { Dag, type DagSpec, type TaskSpec } from "../../src/sdk/dag.js";
import { toCallbackList } from "../../src/sdk/dag-callbacks.js";
import * as deadlines from "../../src/sdk/deadlines.js";
import { asyncCallbackRef, callbackRef, deadlineReferenceRef } from "../../src/sdk/python.js";

const noop = (_ctx: CallbackContext): void => undefined;

function escalate(_ctx: CallbackContext): void {}

describe("toCallbackList", () => {
  it("takes nothing, one callback or a list", () => {
    const ref = callbackRef("my_plugin.alerts.notify");

    expect(toCallbackList("f", undefined)).toEqual([]);
    expect(toCallbackList("f", noop)).toEqual([noop]);
    expect(toCallbackList("f", [noop, ref])).toEqual([noop, ref]);
    expect(toCallbackList("f", [])).toEqual([]);
  });

  it.each([
    ["null", null, "f must be a function or a callbackRef(), or an array of them, not null"],
    [
      "a string",
      "notify",
      "f must be a function or a callbackRef(), or an array of them, not a string",
    ],
    ["a bad item", [noop, 5], "f[1] must be a function or a callbackRef()"],
    [
      "an async reference",
      [asyncCallbackRef("my_plugin.alerts.slack")],
      "f[0] is an asyncCallbackRef(), which only a deadline alert takes",
    ],
    [
      "a reference with an executor",
      callbackRef("my_plugin.alerts.notify", {}, { executor: "CeleryExecutor" }),
      "f sets an executor, which only the callback of a deadline alert takes",
    ],
  ])("rejects %s", (_label, value, message) => {
    expect(() => toCallbackList("f", value)).toThrow(message);
  });
});

describe("callbacks on a task", () => {
  const taskWith = (spec: TaskSpec) => () => new Dag("d").task("t", async () => undefined, spec);

  it.each([
    "onExecuteCallback",
    "onSuccessCallback",
    "onFailureCallback",
    "onRetryCallback",
    "onSkippedCallback",
  ])("takes %s as a function, a reference or a list", (field) => {
    expect(taskWith({ [field]: noop })).not.toThrow();
    expect(taskWith({ [field]: callbackRef("my_plugin.alerts.notify") })).not.toThrow();
    expect(
      taskWith({ [field]: [noop, callbackRef("my_plugin.alerts.notify"), noop] }),
    ).not.toThrow();
  });

  it("names the task and the field of a bad callback", () => {
    expect(taskWith({ onFailureCallback: "page" as never })).toThrow(
      'onFailureCallback in the spec for Dag "d" task "t" must be a function',
    );
  });

  it("takes a function without a queue, since it runs inside the task", () => {
    expect(taskWith({ onFailureCallback: noop })).not.toThrow();
  });

  it("takes an inline function, which a task needs no name for", () => {
    expect(taskWith({ onSuccessCallback: (ctx) => void ctx.source })).not.toThrow();
  });

  it("rejects an asyncCallbackRef and an executor", () => {
    expect(
      taskWith({ onFailureCallback: asyncCallbackRef("my_plugin.alerts.slack") as never }),
    ).toThrow("only a deadline alert takes");
    expect(
      taskWith({
        onFailureCallback: callbackRef("my_plugin.alerts.notify", {}, { executor: "x" }),
      }),
    ).toThrow("only the callback of a deadline alert takes");
  });
});

describe("callbacks on a Dag", () => {
  const dagWith = (spec: DagSpec) => () => new Dag("d", spec);

  it("takes a function, a reference or a list once the Dag has a queue", () => {
    expect(dagWith({ queue: "typescript", onSuccessCallback: noop })).not.toThrow();
    expect(
      dagWith({
        callbackQueue: "typescript",
        onFailureCallback: [noop, callbackRef("my_plugin.alerts.notify")],
      }),
    ).not.toThrow();
  });

  it("needs a queue for a function, since the scheduler cannot tell which coordinator serves the Dag", () => {
    expect(dagWith({ onFailureCallback: noop })).toThrow(
      'Dag "d" has a callback function, which runs through a coordinator, so its spec needs a callbackQueue or a queue',
    );
  });

  it("needs no queue for a Python reference", () => {
    expect(dagWith({ onFailureCallback: callbackRef("my_plugin.alerts.notify") })).not.toThrow();
  });

  it("rejects a Dag callback of another type", () => {
    expect(() => new Dag("d", { onRetryCallback: noop } as never)).toThrow(
      'Unknown option "onRetryCallback" in the spec for Dag "d"',
    );
  });

  it.each(["executor", "callbackQueue", "callbackExecutor"])("rejects a blank %s", (field) => {
    expect(dagWith({ [field]: " " } as DagSpec)).toThrow(
      `${field} in the spec for Dag "d" must be a non-blank string`,
    );
  });

  it("takes the executor of a Dag and of a task, and the Dag callback fields only on a Dag", () => {
    expect(() => new Dag("d", { onExecuteCallback: noop } as never)).toThrow("Unknown option");
    expect(() => new Dag("d").task("t", async () => undefined, { executor: "x" })).not.toThrow();
  });
});

describe("deadline alerts", () => {
  const alert = (fields: Record<string, unknown> = {}) => ({
    reference: deadlines.dagRunQueuedAt(),
    interval: 3600,
    callback: escalate,
    ...fields,
  });
  const dagWith =
    (...alerts: unknown[]) =>
    () =>
      new Dag("d", { queue: "typescript", deadline: alerts as never });

  it("takes a named function, a reference and an async reference", () => {
    expect(
      dagWith(
        alert({ name: "sla" }),
        alert({
          callback: callbackRef("my_plugin.alerts.page", {}, { executor: "CeleryExecutor" }),
        }),
        alert({ callback: asyncCallbackRef("my_plugin.alerts.slack", {}, { queue: "fast" }) }),
        alert({ reference: deadlineReferenceRef("my_plugin.deadlines.Landed"), interval: 0 }),
      ),
    ).not.toThrow();
  });

  it("takes one function in several alerts, and one alert object twice", () => {
    const shared = alert();

    expect(dagWith(shared, shared, alert({ interval: 60 }))).not.toThrow();
  });

  it("must be an array of objects", () => {
    expect(() => new Dag("d", { deadline: alert() as never })).toThrow(
      'deadline in the spec for Dag "d" must be an array of deadline alerts',
    );
    expect(dagWith(5)).toThrow(
      'deadline[0] in the spec for Dag "d" must be an object, not a number',
    );
  });

  it("rejects an unknown option", () => {
    expect(dagWith(alert({ when: 1 }))).toThrow(
      'Unknown option "when" in deadline[0] in the spec for Dag "d"',
    );
  });

  it.each([
    ["negative", -1],
    ["infinite", Infinity],
    ["not a number", "3600"],
  ])("rejects an interval that is %s", (_label, interval) => {
    expect(dagWith(alert({ interval }))).toThrow("interval of deadline[0]");
  });

  it("rejects a reference that did not come from the deadlines module", () => {
    expect(dagWith(alert({ reference: { kind: "deadlineReference" } }))).toThrow(
      'reference of deadline[0] in the spec for Dag "d" must come from the deadlines module',
    );
  });

  it("rejects a blank name", () => {
    expect(dagWith(alert({ name: " " }))).toThrow("name of deadline[0]");
  });

  it("rejects a function with no name, which the runtime could not find", () => {
    const [anonymous] = [(_ctx: CallbackContext) => undefined];

    expect(anonymous!.name).toBe("");
    expect(dagWith(alert({ callback: anonymous }))).toThrow(/is an anonymous function/);
  });

  it("rejects an arrow function written in the callback field, which takes the name callback", () => {
    const inline = alert({ callback: (_ctx: CallbackContext) => undefined });

    expect(dagWith(inline)).toThrow(/An arrow function written in the callback field/);
  });

  it("rejects two different functions with one name", () => {
    const other = { escalate: (_ctx: CallbackContext) => undefined }.escalate;

    expect(dagWith(alert(), alert({ callback: other }))).toThrow(
      'calls a function named "escalate", and another deadline alert of the Dag calls a different function',
    );
  });

  it("rejects a callback that is not a function or a reference", () => {
    expect(dagWith(alert({ callback: "escalate" }))).toThrow(
      'callback of deadline[0] in the spec for Dag "d" must be a named function',
    );
  });

  describe("queue and executor", () => {
    it("takes them on a function callback", () => {
      expect(dagWith(alert({ queue: "typescript", executor: "CeleryExecutor" }))).not.toThrow();
    });

    it("rejects an executor without a queue", () => {
      expect(dagWith(alert({ executor: "CeleryExecutor" }))).toThrow(
        "sets an executor without a queue",
      );
    });

    it("rejects either on a callback that a function does not run", () => {
      for (const callback of [
        callbackRef("my_plugin.alerts.page"),
        asyncCallbackRef("my_plugin.alerts.slack"),
      ]) {
        expect(dagWith(alert({ callback, queue: "typescript" }))).toThrow(
          "only a function callback takes",
        );
      }
    });

    it("needs the Dag to have a queue for a function without its own", () => {
      expect(() => new Dag("d", { deadline: [alert()] })).toThrow(
        'Dag "d" has a callback function, which runs through a coordinator',
      );
      expect(
        () => new Dag("d", { callbackQueue: "typescript", deadline: [alert()] }),
      ).not.toThrow();
      expect(() => new Dag("d", { deadline: [alert({ queue: "typescript" })] })).not.toThrow();
    });

    it("needs no queue for a Python callback", () => {
      expect(
        () =>
          new Dag("d", {
            deadline: [
              alert({ callback: callbackRef("my_plugin.alerts.page") }),
              alert({ callback: asyncCallbackRef("my_plugin.alerts.slack") }),
            ],
          }),
      ).not.toThrow();
    });
  });
});
