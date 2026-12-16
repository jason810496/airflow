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

import {
  pythonAsyncCallbackForm,
  pythonCallbackForm,
  PythonAsyncCallbackRef,
  PythonCallbackRef,
} from "../../src/sdk/callback-refs.js";
import { readDeadlineReference } from "../../src/sdk/deadline-reference.js";
import * as deadlines from "../../src/sdk/deadlines.js";
import { asyncCallbackRef, callbackRef, deadlineReferenceRef } from "../../src/sdk/python.js";
import { timedelta } from "../../src/sdk/python-kwargs.js";

describe("callbackRef", () => {
  it("keeps the path, the arguments Python decodes, and the executor", () => {
    const ref = callbackRef(
      "my_plugin.alerts.notify",
      {
        channel: "#ops",
        retries: 3,
        nested: { at: new Date(1_000), wait: timedelta({ seconds: 5 }) },
      },
      { executor: "CeleryExecutor" },
    );

    expect(ref).toBeInstanceOf(PythonCallbackRef);
    expect(ref.kind).toBe("pythonCallbackRef");
    expect(pythonCallbackForm(ref)).toEqual({
      path: "my_plugin.alerts.notify",
      kwargs: {
        channel: "#ops",
        retries: 3,
        nested: {
          __type: "dict",
          __var: {
            at: { __type: "datetime", __var: 1 },
            wait: { __type: "timedelta", __var: 5 },
          },
        },
      },
      executor: "CeleryExecutor",
    });
  });

  it("leaves the executor out when none is set, and takes no arguments", () => {
    expect(pythonCallbackForm(callbackRef("my_plugin.alerts.notify"))).toEqual({
      path: "my_plugin.alerts.notify",
      kwargs: {},
    });
  });

  it("freezes what it kept, so the author's object cannot change it", () => {
    const kwargs = { tags: ["a"] };
    const ref = callbackRef("my_plugin.alerts.notify", kwargs);

    kwargs.tags.push("b");

    expect(pythonCallbackForm(ref).kwargs).toEqual({ tags: ["a"] });
    expect(Object.isFrozen(pythonCallbackForm(ref).kwargs)).toBe(true);
  });

  it.each([
    ["a path with no module", "notify"],
    ["a path with a space", "my_plugin. notify"],
    ["an empty path", ""],
  ])("rejects %s", (_label, path) => {
    expect(() => callbackRef(path)).toThrow(
      /callbackRef\(\) needs the import path of a Python callback/,
    );
  });

  it("rejects the reserved argument name context", () => {
    expect(() => callbackRef("my_plugin.alerts.notify", { context: 1 })).toThrow(
      'callbackRef() arguments cannot use the name "context"',
    );
  });

  it("rejects arguments that Python cannot hold", () => {
    expect(() => callbackRef("my_plugin.alerts.notify", { fn: () => 1 } as never)).toThrow(
      "callbackRef() argument fn holds a function",
    );
    expect(() => callbackRef("my_plugin.alerts.notify", "x" as never)).toThrow(
      "callbackRef() arguments must be an object",
    );
  });

  it("rejects an unknown or blank option", () => {
    expect(() => callbackRef("my_plugin.alerts.notify", {}, { queue: "q" } as never)).toThrow(
      'Unknown option "queue" for callbackRef()',
    );
    expect(() => callbackRef("my_plugin.alerts.notify", {}, { executor: " " })).toThrow(
      "callbackRef() executor must be a non-blank string",
    );
  });
});

describe("asyncCallbackRef", () => {
  it("keeps the path, the arguments and the triggerer queue", () => {
    const ref = asyncCallbackRef("my_plugin.alerts.slack", { channel: "#ops" }, { queue: "fast" });

    expect(ref).toBeInstanceOf(PythonAsyncCallbackRef);
    expect(ref.kind).toBe("pythonAsyncCallbackRef");
    expect(pythonAsyncCallbackForm(ref)).toEqual({
      path: "my_plugin.alerts.slack",
      kwargs: { channel: "#ops" },
      queue: "fast",
    });
  });

  it("takes a queue and not an executor", () => {
    expect(() =>
      asyncCallbackRef("my_plugin.alerts.slack", {}, { executor: "x" } as never),
    ).toThrow('Unknown option "executor" for asyncCallbackRef()');
    expect(() => asyncCallbackRef("my_plugin.alerts.slack", { context: 1 })).toThrow(
      'asyncCallbackRef() arguments cannot use the name "context"',
    );
  });
});

describe("deadlineReferenceRef", () => {
  it("keeps the class path and the arguments", () => {
    const reference = deadlineReferenceRef("my_plugin.deadlines.Landed", { batch: "eu" });

    expect(readDeadlineReference(reference, "reference")).toEqual({
      kind: "python",
      path: "my_plugin.deadlines.Landed",
      kwargs: { batch: "eu" },
    });
    expect(reference.kind).toBe("deadlineReference");
  });

  it("rejects a path that is not a class path", () => {
    expect(() => deadlineReferenceRef("Landed")).toThrow(
      "deadlineReferenceRef() needs the import path of a deadline reference class",
    );
  });
});

describe("the deadlines module", () => {
  const form = (reference: unknown) => readDeadlineReference(reference, "reference");

  it("builds the references Airflow ships", () => {
    expect(form(deadlines.dagRunLogicalDate())).toEqual({ kind: "dag_run_logical_date" });
    expect(form(deadlines.dagRunQueuedAt())).toEqual({ kind: "dag_run_queued_at" });
    expect(form(deadlines.averageRuntime())).toEqual({ kind: "average_runtime" });
    expect(form(deadlines.averageRuntime({ maxRuns: 20, minRuns: 5 }))).toEqual({
      kind: "average_runtime",
      max_runs: 20,
      min_runs: 5,
    });
  });

  it("writes a fixed time as one instant with an offset, whatever form it came in", () => {
    const instant = "2026-12-31T00:00:00.000+00:00";

    expect(form(deadlines.fixedDatetime(new Date("2026-12-31T00:00:00Z")))).toEqual({
      kind: "fixed_datetime",
      at: instant,
    });
    expect(form(deadlines.fixedDatetime("2026-12-31T00:00:00Z"))).toEqual({
      kind: "fixed_datetime",
      at: instant,
    });
    expect(form(deadlines.fixedDatetime("2026-12-31T01:00:00+01:00"))).toEqual({
      kind: "fixed_datetime",
      at: instant,
    });
  });

  it.each([
    ["a string with no offset", "2026-12-31T00:00:00"],
    ["a date only", "2026-12-31"],
    ["a day that does not exist", "2026-02-30T00:00:00Z"],
    ["an invalid Date", new Date("nope")],
    ["a number", 5],
  ])("rejects %s as a fixed time", (_label, value) => {
    expect(() => deadlines.fixedDatetime(value as never)).toThrow(/fixedDatetime\(\)/);
  });

  it.each([
    ["zero runs", { maxRuns: 0 }],
    ["a fraction of a run", { minRuns: 1.5 }],
    ["more minimum runs than the maximum", { maxRuns: 3, minRuns: 4 }],
    ["more minimum runs than the default maximum", { minRuns: 11 }],
    ["an unknown option", { runs: 3 }],
  ])("rejects %s in averageRuntime()", (_label, options) => {
    expect(() => deadlines.averageRuntime(options as never)).toThrow(/averageRuntime\(\)/);
  });

  it("exports only the builders", () => {
    expect(Object.keys(deadlines).sort()).toEqual([
      "averageRuntime",
      "dagRunLogicalDate",
      "dagRunQueuedAt",
      "fixedDatetime",
    ]);
  });
});
