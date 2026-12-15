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

import { Dag, type DagSpec, type TaskSpec } from "../../src/sdk/dag.js";
import { checkParams, type Param } from "../../src/sdk/params.js";

describe("checkParams", () => {
  it("accepts a value, a null default and a required param", () => {
    expect(() =>
      checkParams("Dag", {
        region: { value: "us", description: "Where", schema: { enum: ["us", "eu"] } },
        note: { value: null },
        owner: { required: true, schema: { type: "string" } },
        limits: { value: { max: 5, tags: ["a", null] } },
      }),
    ).not.toThrow();
  });

  it("accepts no params at all", () => {
    expect(() => checkParams("Dag", undefined)).not.toThrow();
    expect(() => checkParams("Dag", {})).not.toThrow();
  });

  it("rejects a param that has both a value and required", () => {
    expect(() => checkParams('Dag "d"', { owner: { value: "x", required: true } })).toThrow(
      'param "owner" of Dag "d" needs a value or required: true, not both',
    );
  });

  it("rejects a param that has neither", () => {
    expect(() => checkParams('Dag "d"', { owner: { description: "who" } })).toThrow(
      'param "owner" of Dag "d" needs a value or required: true',
    );
    expect(() => checkParams('Dag "d"', { owner: { value: undefined } })).toThrow(
      "needs a value or required: true",
    );
  });

  it("rejects required: false", () => {
    expect(() => checkParams("Dag", { owner: { required: false, value: 1 } })).toThrow(
      'key "required" must be true',
    );
  });

  it.each([
    ["a Date", new Date()],
    ["a function", () => 1],
    ["a nested Date", { at: new Date() }],
    ["a Map", new Map()],
    ["NaN", Number.NaN],
  ])("rejects a value that is %s", (_name, value) => {
    expect(() => checkParams("Dag", { p: { value } })).toThrow(/JSON cannot carry/);
  });

  it("rejects a schema that is not plain JSON", () => {
    expect(() => checkParams("Dag", { p: { value: 1, schema: { at: new Date() } } })).toThrow(
      /key "schema" holds a Date/,
    );
    expect(() => checkParams("Dag", { p: { value: 1, schema: [] } })).toThrow(
      'key "schema" must be a JSON Schema object',
    );
  });

  it("rejects a description that is not a string", () => {
    expect(() => checkParams("Dag", { p: { value: 1, description: 3 } })).toThrow(
      'key "description" must be a string',
    );
  });

  it("rejects an empty name and an unknown key", () => {
    expect(() => checkParams("Dag", { "": { value: 1 } })).toThrow("an empty name");
    expect(() => checkParams("Dag", { p: { value: 1, default: 2 } })).toThrow(
      'has an unknown key "default"',
    );
  });

  it("rejects params that are not an object of params", () => {
    expect(() => checkParams("Dag", [])).toThrow("must be an object of params by name");
    expect(() => checkParams("Dag", { p: 3 })).toThrow("must be an object of { value, ... }");
  });
});

describe("the params option", () => {
  it("is accepted by a Dag and by a task, and kept on the spec", () => {
    const dag = new Dag("d", { params: { owner: { required: true } } });
    dag.task("t", async () => undefined, { params: { limit: { value: 5 } } });

    expect(dag.spec.params).toEqual({ owner: { required: true } });
  });

  it("is rejected at the Dag, naming it", () => {
    expect(
      () => new Dag("d", { params: { p: { value: 1, required: true } } } as unknown as DagSpec),
    ).toThrow('param "p" of Dag "d" needs a value or required: true, not both');
  });

  it("is rejected at the task, naming it", () => {
    const dag = new Dag("d");
    expect(() =>
      dag.task("t", async () => undefined, { params: { p: {} } } as unknown as TaskSpec),
    ).toThrow('param "p" of task "t" of Dag "d" needs a value or required: true');
  });

  it("is a type error for a param with both or neither of value and required", () => {
    // @ts-expect-error a param has a value or required: true, not both
    const both: Param = { value: 1, required: true };
    // @ts-expect-error a param has a value or required: true, not neither
    const neither: Param = { description: "x" };
    expect([both, neither]).toHaveLength(2);
  });

  it("is rejected on a scheduled Dag when a param has no default, as Python's DAG does", () => {
    const params = { owner: { required: true } } as const;

    expect(() => new Dag("d", { schedule: "@daily", params })).toThrow(
      'Dag "d" is not allowed to define a schedule, as param "owner" has no default value',
    );
    expect(() => new Dag("d", { schedule: "@once", params })).toThrow(/not allowed to define/);
    expect(() => new Dag("d", { params })).not.toThrow();
    expect(
      () => new Dag("d", { schedule: "@daily", params: { owner: { value: "me" } } }),
    ).not.toThrow();
    // A task's own required param is left to the run, as Python does.
    const dag = new Dag("d", { schedule: "@daily" });
    expect(() => dag.task("t", async () => undefined, { params })).not.toThrow();
  });

  it("cannot be changed through the object the author passed", () => {
    const params = { limit: { value: 5, schema: { type: "integer" } } };
    const dag = new Dag("d", { params });
    params.limit.value = 6;
    params.limit.schema.type = "string";

    expect(dag.spec.params).toEqual({ limit: { value: 5, schema: { type: "integer" } } });
  });
});
