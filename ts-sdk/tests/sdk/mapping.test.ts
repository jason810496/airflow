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

import { describe, expect, expectTypeOf, it, vi } from "vitest";

import { serializeDag } from "../../src/coordinator/serde.js";
import type { TaskClient } from "../../src/sdk/client.js";
import {
  Dag,
  finalizeDag,
  getDagOrderEdges,
  getDagTaskMapCallables,
  getDagTaskRecords,
  Label,
  type TaskRef,
} from "../../src/sdk/dag.js";
import type { MappedTaskRef, MapSource, XComSequence, ZipSource } from "../../src/sdk/mapping.js";
import { runInTaskScope, type TaskContext } from "../../src/sdk/task.js";

type Json = Record<string, unknown>;

function tasksOf(dag: Dag): Record<string, Json> {
  const data = serializeDag(dag, "", ".") as Json;
  return Object.fromEntries(
    (data["tasks"] as { __var: Json }[]).map((t) => [t.__var["task_id"] as string, t.__var]),
  );
}

const ref = (taskId: string) => ({ task_id: taskId, key: "return_value" });
const xcomref = (inner: Json) => ({ __type: "xcomref", __var: inner });

function declare() {
  const dag = new Dag("mapping");
  const listFiles = dag.task("list_files", async (): Promise<string[]> => ["a.csv", "b.csv"]);
  const listOther = dag.task("list_other", async (): Promise<string[]> => ["c.csv"]);
  const measure = dag.task(
    "measure",
    async ({ path, bucket }: { path: string; bucket: string }) => path.length + bucket.length,
  );
  return { dag, files: listFiles(), other: listOther(), measure };
}

describe("expand", () => {
  it("writes a mapped task as Python writes a decorated one", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    expectTypeOf(sizes).toEqualTypeOf<MappedTaskRef<number>>();

    const tasks = tasksOf(dag);

    expect(tasks["measure"]).toMatchObject({
      _is_mapped: true,
      _expand_input_attr: "op_kwargs_expand_input",
      _disallow_kwargs_override: false,
      op_kwargs_expand_input: {
        type: "dict-of-lists",
        value: { __type: "dict", __var: { path: xcomref(ref("list_files")) } },
      },
      partial_kwargs: { op_kwargs: { __type: "dict", __var: { bucket: "raw" } }, op_args: [] },
      _arg_bindings: [
        { name: "bucket", kind: "param" },
        { name: "path", kind: "param" },
      ],
    });
    expect(tasks["list_files"]!["downstream_task_ids"]).toEqual(["measure"]);
  });

  it("writes map, zip and concat as the xcomref Python writes", () => {
    const { dag, files, other, measure } = declare();
    const trim = (path: string) => path.trim();
    measure.expand({
      path: files.concat(other).map(trim),
      bucket: files.zip(other, { padding: null }).map(([a]) => a ?? "none"),
    });

    const expandInput = (tasksOf(dag)["measure"]!["op_kwargs_expand_input"] as Json)[
      "value"
    ] as Json;

    expect((expandInput["__var"] as Json)["path"]).toEqual(
      xcomref({
        type: "map",
        arg: { type: "concat", args: [ref("list_files"), ref("list_other")] },
        callables: [trim.toString()],
      }),
    );
    expect(((expandInput["__var"] as Json)["bucket"] as Json)["__var"]).toMatchObject({
      type: "map",
      arg: { type: "zip", args: [ref("list_files"), ref("list_other")], fillvalue: null },
    });
    expect(tasksOf(dag)["list_other"]!["downstream_task_ids"]).toEqual(["measure"]);
  });

  it("expands over literal lists and records", () => {
    const dag = new Dag("literals");
    const tag = dag.task("tag", async ({ entry, n }: { entry: [string, string]; n: number }) => {
      void entry;
      return n;
    });
    tag.expand({ entry: { env: "prod", team: "data" }, n: [1, 2] });

    const value = (tasksOf(dag)["tag"]!["op_kwargs_expand_input"] as Json)["value"] as Json;

    expect(value["__var"]).toEqual({
      entry: { __type: "dict", __var: { env: "prod", team: "data" } },
      n: [1, 2],
    });
  });

  it("chains map callables into one wrapper, which the runtime finds by the argument's name", () => {
    const { dag, files, measure } = declare();
    const trim = (path: string) => path.trim();
    const upper = (path: string) => path.toUpperCase();
    measure.partial({ bucket: "raw" }).expand({ path: files.map(trim).map(upper) });

    expect(getDagTaskMapCallables(dag, "measure", "path")).toEqual([trim, upper]);
    expect(getDagTaskMapCallables(dag, "measure", "bucket")).toBeUndefined();
    expect(getDagTaskMapCallables(dag, "list_files", "path")).toBeUndefined();
  });
});

describe("expandKwargs", () => {
  it("writes one kwargs entry, which the runtime spreads into the handler's arguments", () => {
    const { dag, files, measure } = declare();
    const toArgs = (path: string) => ({ path });
    measure.partial({ bucket: "raw" }).expandKwargs(files.map(toArgs));

    const task = tasksOf(dag)["measure"]!;

    expect(task["_arg_bindings"]).toEqual([{ name: "bucket", kind: "param" }, { kind: "kwargs" }]);
    expect(task["_disallow_kwargs_override"]).toBe(true);
    expect(task["op_kwargs_expand_input"]).toEqual({
      type: "list-of-dicts",
      value: xcomref({ type: "map", arg: ref("list_files"), callables: [toArgs.toString()] }),
    });
    expect(getDagTaskMapCallables(dag, "measure", "**")).toEqual([toArgs]);
  });

  it("writes a literal list of objects", () => {
    const { dag, measure } = declare();
    measure.partial({ bucket: "raw" }).expandKwargs([{ path: "a.csv" }, { path: "b.csv" }]);

    expect(tasksOf(dag)["measure"]!["op_kwargs_expand_input"]).toEqual({
      type: "list-of-dicts",
      value: [
        { __type: "dict", __var: { path: "a.csv" } },
        { __type: "dict", __var: { path: "b.csv" } },
      ],
    });
  });
});

describe("a reduce", () => {
  it("reads a mapped task whole, as a sequence binding", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const summarize = dag.task("summarize", async ({ sizes }: { sizes: XComSequence<number> }) => {
      return sizes.length();
    });
    summarize({ sizes });

    const tasks = tasksOf(dag);

    expect(tasks["summarize"]!["_arg_bindings"]).toEqual([
      { name: "sizes", kind: "sequence", task_id: "measure" },
    ]);
    expect(tasks["measure"]!["downstream_task_ids"]).toEqual(["summarize"]);
  });
});

describe("refusals", () => {
  it("keeps map() outermost", () => {
    const { files } = declare();
    const mapped = files.map((path) => path) as unknown as TaskRef<string[]>;

    expect(() => files.zip(mapped)).toThrow(/not a map\(\) or zip\(\) result; call map\(\) last/);
  });

  it("takes no async map callable", () => {
    const { files } = declare();
    // A compile error too: MapCallable rejects a callable returning a promise.
    const asyncCallable = (async (path: string) => path) as never;
    expect(() => files.map(asyncCallable)).toThrow(/cannot be async/);
  });

  it("takes no undefined padding", () => {
    const { files, other } = declare();
    expect(() => files.zip(other, { padding: undefined as never })).toThrow(/pad with null/);
  });

  it("calls a task once, mapped or not", () => {
    const { files, measure } = declare();
    measure.expand({ path: files, bucket: ["raw"] });
    expect(() => measure({ path: "a", bucket: "b" })).toThrow(/was already called/);
  });

  it("takes an argument from partial() or expand(), not both", () => {
    const { files, measure } = declare();
    expect(() =>
      measure.partial({ bucket: "raw" }).expand({ path: files, bucket: ["eu"] } as never),
    ).toThrow(/given by both partial\(\) and expand\(\)/);
  });

  it("takes a source only in expand() and expandKwargs()", () => {
    const { files, measure } = declare();
    expect(() => measure({ path: files.map((p) => p) as never, bucket: "raw" })).toThrow(
      /only expand\(\) and expandKwargs\(\) take/,
    );
  });

  it("needs an argument to expand over", () => {
    const { measure } = declare();
    expect(() => measure.expand({} as never)).toThrow(/names no argument to expand over/);
  });

  it("needs elements to expand over", () => {
    const { measure } = declare();
    expect(() => measure.expand({ path: "a.csv" as never, bucket: ["raw"] })).toThrow(
      /has no elements to expand over/,
    );
  });
});

describe("a mapped task's settings", () => {
  it("go in partial_kwargs, as Python writes them, except the two dates", () => {
    const dag = new Dag("settings", { queue: "ts" });
    const start = new Date("2025-02-01T00:00:00Z");
    const measure = dag.task("measure", async ({ path }: { path: string }) => path.length, {
      retries: 3,
      retryDelay: 5,
      pool: "p",
      doXcomPush: false,
      startDate: start,
    });
    measure.expand({ path: ["a", "bb"] });

    const task = tasksOf(dag)["measure"]!;

    expect(task["partial_kwargs"]).toEqual({
      retries: 3,
      retry_delay: { __type: "timedelta", __var: 5 },
      pool: "p",
      do_xcom_push: false,
      queue: "ts",
      op_kwargs: { __type: "dict", __var: {} },
      op_args: [],
    });
    expect(task["start_date"]).toBe(start.getTime() / 1000);
    for (const key of ["retries", "retry_delay", "pool", "do_xcom_push", "queue"]) {
      expect(task).not.toHaveProperty(key);
    }
  });

  it("stay at the top level of a task that is not mapped", () => {
    const dag = new Dag("plain");
    dag.task("measure", async () => 1, { retries: 3 })();

    expect(tasksOf(dag)["measure"]).toMatchObject({ retries: 3 });
    expect(tasksOf(dag)["measure"]).not.toHaveProperty("partial_kwargs");
  });
});

describe("a mapped task on an edge", () => {
  it("goes wherever a task reference goes, as either end", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const cleanup = dag.task("cleanup", async () => undefined)();
    const notify = dag.task("notify", async () => undefined)();
    const audit = dag.task("audit", async () => undefined)();

    expect(sizes.before(cleanup)).toBe(sizes);
    notify.after(sizes);
    audit.after(Label.of("each").on(sizes));

    expect(getDagOrderEdges(dag)).toEqual(
      expect.arrayContaining([
        { upstream: "measure", downstream: "cleanup" },
        { upstream: "measure", downstream: "notify" },
        { upstream: "measure", downstream: "audit", label: "each" },
      ]),
    );
    expect(tasksOf(dag)["measure"]!["downstream_task_ids"]).toEqual(["audit", "cleanup", "notify"]);
  });

  it("must be the one this Dag handed out", () => {
    const { dag, files, measure } = declare();
    measure.partial({ bucket: "raw" }).expand({ path: files });
    const other = declare();
    const foreign = other.measure.partial({ bucket: "raw" }).expand({ path: other.files });
    const cleanup = dag.task("cleanup", async () => undefined)();

    expect(() => cleanup.after(foreign)).toThrow(/comes from Dag|did not hand out/);
  });

  it("is not a literal inside an input", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const sink = dag.task("sink", async (_: { sizes: unknown }) => undefined);

    expect(() => sink({ sizes: [sizes] as never })).toThrow(/holds a reference to "measure"/);
  });
});

describe("a mapped task as a branch target", () => {
  async function runDecider(dag: Dag, taskId: string, args: unknown = {}) {
    const skipDownstreamTasks = vi.fn(async () => undefined);
    const client = { skipDownstreamTasks, setXCom: async () => undefined } as unknown as TaskClient;
    const ctx = { dagId: dag.dagId, taskId } as unknown as TaskContext;
    const handler = getDagTaskRecords(dag).get(taskId)!.fn;
    const returned = await runInTaskScope({ ctx, client }, () =>
      (handler as (args: unknown) => Promise<unknown>)(args),
    );
    return { returned, skipDownstreamTasks };
  }

  it("is named by then and else, and skipped as a whole", async () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const fallback = dag.task("fallback", async () => undefined)();
    dag
      .if(async () => false, undefined, { taskId: "gate" })
      .then(sizes)
      .else(fallback);

    finalizeDag(dag);
    const { skipDownstreamTasks } = await runDecider(dag, "gate");

    expect(skipDownstreamTasks).toHaveBeenCalledWith(["measure"]);
    expect(tasksOf(dag)["gate"]!["downstream_task_ids"]).toEqual(["fallback", "measure"]);
  });

  it("is a case a switch can choose, and skip", async () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const fallback = dag.task("fallback", async () => undefined)();
    dag
      .switch(async () => fallback, undefined, { taskId: "pick" })
      .case(sizes)
      .case(fallback);

    finalizeDag(dag);
    const { returned, skipDownstreamTasks } = await runDecider(dag, "pick");

    expect(returned).toBe("fallback");
    expect(skipDownstreamTasks).toHaveBeenCalledWith(["measure"]);
  });

  it("is a case a switch can choose to run", async () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const fallback = dag.task("fallback", async () => undefined)();
    dag
      .switch(async () => sizes, undefined, { taskId: "pick" })
      .case(sizes)
      .case(fallback);

    finalizeDag(dag);
    const { returned, skipDownstreamTasks } = await runDecider(dag, "pick");

    expect(returned).toBe("measure");
    expect(skipDownstreamTasks).toHaveBeenCalledWith(["fallback"]);
  });
});

describe("what is left to the Dag read", () => {
  it("fails a partial that is never expanded, naming it", () => {
    const { dag, measure } = declare();
    measure.partial({ bucket: "raw" });

    expect(() => finalizeDag(dag)).toThrow(/partial\(\) of task "measure".*never expanded/);
  });

  it("leaves a task called plainly after a spare partial alone", () => {
    const { dag, files, measure } = declare();
    measure.partial({ bucket: "raw" });
    measure({ path: files, bucket: "raw" });

    expect(() => finalizeDag(dag)).not.toThrow();
  });

  it("fails an expand with no key, though every other argument is optional", () => {
    const dag = new Dag("optional");
    const sized = dag.task("sized", async ({ min = 5 }: { min?: number }) => min);

    expect(() => sized.expand({})).toThrow(/names no argument to expand over/);
    expect(() => sized.partial({ min: 1 }).expand({} as never)).toThrow(
      /names no argument to expand over/,
    );
  });

  it("fails a task that expands over an upstream with triggerRule always", () => {
    const dag = new Dag("always");
    const files = dag.task("files", async (): Promise<string[]> => [])();
    const sized = dag.task("sized", async (_: { path: string }) => 1, { triggerRule: "always" });
    const sizedKwargs = dag.task("sized_kwargs", async (_: { path: string }) => 1, {
      triggerRule: "always",
    });

    expect(() => sized.expand({ path: files })).toThrow(/triggerRule "always"/);
    expect(() => sizedKwargs.expandKwargs(files.map((path) => ({ path })))).toThrow(
      /triggerRule "always"/,
    );
  });

  it("allows triggerRule always where nothing upstream is expanded over", () => {
    const dag = new Dag("always_literal");
    const sized = dag.task("sized", async (_: { path: string }) => 1, { triggerRule: "always" });

    expect(() => sized.expand({ path: ["a", "b"] })).not.toThrow();
  });

  it("fails a spec that still sets mapIndexTemplate, naming setRenderedMapIndex", () => {
    const dag = new Dag("template");

    expect(() =>
      dag.task("sized", async () => 1, { mapIndexTemplate: "{{ x }}" } as never),
    ).toThrow(/mapIndexTemplate.*setRenderedMapIndex/);
  });

  it("takes an upstream from another Dag object as no source", () => {
    const { measure } = declare();
    const { files } = declare();

    expect(() => measure.partial({ bucket: "raw" }).expand({ path: files })).toThrow(
      /was not returned by this Dag's "list_files"/,
    );
  });
});

describe("compile-time checks", () => {
  it("rejects what ADR-0016 and ts-sdk ADR-0004 say tsc rejects", () => {
    const { dag, files, other, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const total = dag.task("total", async ({ n }: { n: number }) => n);
    const reduce = dag.task("reduce", async ({ sizes }: { sizes: XComSequence<number> }) => {
      return sizes.length();
    });
    const anything = dag.task("anything", async (args: Record<string, number>) => args);

    // Nothing runs: this only has to compile or fail to.
    const compileOnly = () => {
      // @ts-expect-error the handler takes no "extra"
      measure.expand({ path: files, bucket: ["a"], extra: ["x"] });
      // @ts-expect-error a required key nobody gives
      measure.expand({ path: files });
      // @ts-expect-error partial and expand both give bucket
      measure.partial({ bucket: "raw" }).expand({ path: files, bucket: ["eu"] });
      // @ts-expect-error partial took every argument, so nothing is left to expand
      measure.partial({ path: "a", bucket: "raw" }).expand({});
      // @ts-expect-error a mapped task is not one value
      total({ n: sizes });
      // @ts-expect-error a string has no elements to expand over
      measure.partial({ bucket: "raw" }).expand({ path: "a.csv" });
      // @ts-expect-error elements of the wrong type
      measure.partial({ bucket: "raw" }).expand({ path: [1, 2] });
      // @ts-expect-error a map() cannot be zipped
      files.zip(other.map((path) => path));
      // @ts-expect-error a zip() cannot be zipped
      files.zip(other.zip(files));
      // @ts-expect-error a zip() cannot be concatenated
      files.concat(other.zip(files));
      // @ts-expect-error a concat() offers only map() and concat()
      files.concat(other).zip(files);
      // @ts-expect-error a zip() offers only map()
      files.zip(other).concat(files);
      // @ts-expect-error a map() offers only map()
      files.map((path) => path).zip(other);
      // @ts-expect-error a map() result is not a whole argument
      total({ n: files.map((path) => path.length) });
      // @ts-expect-error a map() result is not a partial() argument
      measure.partial({ bucket: files.map((path) => path) });
      // @ts-expect-error map() is for a reference with elements
      total({ n: 1 }).map((n: number) => n);
      // @ts-expect-error a map() callable is synchronous
      files.map(async (path) => path);
      // @ts-expect-error an argument type with no known keys cannot be expanded
      anything.expand({ a: [1] });
      // @ts-expect-error an argument type with no known keys cannot be expanded
      anything.expandKwargs([{ a: 1 }]);
      // @ts-expect-error an argument type with no known keys cannot be expanded
      anything.partial({ a: 1 });
      // @ts-expect-error a number is no padding the zip can use as undefined
      files.zip(other, { padding: undefined });
      // Accepted: a reduce, where the argument is a sequence.
      reduce({ sizes });
      // Accepted: a source in an expand.
      measure.partial({ bucket: "raw" }).expand({ path: files.zip(other).map(([a]) => a) });
    };
    void compileOnly;

    expectTypeOf(sizes).toEqualTypeOf<MappedTaskRef<number>>();
    // A concat() result is a source a zip() takes, whose element it contributes.
    expectTypeOf(files.zip(files.concat(other))).toEqualTypeOf<ZipSource<[string, string]>>();
    expectTypeOf(files.zip(sizes, { padding: null })).toEqualTypeOf<
      ZipSource<[string | null, number | null]>
    >();
    expectTypeOf(files.map((path) => path.length).map((n) => String(n))).toEqualTypeOf<
      MapSource<string>
    >();
    // A record's element is its [key, value] pair.
    const byName = dag.task("by_name", async (): Promise<Record<string, number>> => ({}))();
    expectTypeOf(byName.map(([name, count]) => `${name}${count}`)).toEqualTypeOf<
      MapSource<string>
    >();
    expect(compileOnly).toBeTypeOf("function");
  });
});

describe("the example of ts-sdk ADR-0004", () => {
  function declareExample() {
    const dag = new Dag("mapping_example", { schedule: "@daily", catchup: false });

    const measure = async ({ path, bucket }: { path: string; bucket: string }) =>
      path.length + bucket.length;
    const sizeIfLarge = async ({ path, min = 5 }: { path: string; min?: number }) =>
      path.length >= min ? path.length : undefined;
    const summarizeSizes = async ({ sizes }: { sizes: XComSequence<number> }) => {
      await sizes.length();
    };

    const listFiles = dag.task("list_files", async (): Promise<string[]> => ["a.csv", "b.csv"]);
    const listOtherFiles = dag.task("list_other_files", async (): Promise<string[]> => ["c.csv"]);
    const files = listFiles();
    const otherFiles = listOtherFiles();

    const measureFile = dag.task("measure_file", measure);
    const sizes = measureFile.partial({ bucket: "raw" }).expand({ path: files });

    const measureGrid = dag.task("measure_grid", measure);
    measureGrid.expand({ path: ["a.csv", "b.csv"], bucket: ["raw", "eu"] });

    const audit = dag.task("audit", async (_: { size: number }) => undefined);
    audit.expand({ size: sizes });

    const tag = dag.task("tag", async (_: { entry: [string, string] }) => undefined);
    tag.expand({ entry: { env: "prod", team: "data" } });

    const summarize = dag.task("summarize", summarizeSizes);
    summarize({ sizes });

    const report = dag.task(
      "report",
      async (_: { sizes: XComSequence<number>; format: string }) => undefined,
    );
    report.partial({ sizes }).expand({ format: ["csv", "pdf"] });

    const measureKwargs = dag.task("measure_kwargs", measure);
    const fileArgs = files.map((path) => ({ path, bucket: "raw" }));
    measureKwargs.expandKwargs(fileArgs);

    const measureSome = dag.task("measure_some", measure);
    measureSome.partial({ bucket: "raw" }).expandKwargs([{ path: "a.csv" }, { path: "b.csv" }]);

    const sizeSome = dag.task("size_some", sizeIfLarge);
    sizeSome.expandKwargs([{ path: "a.csv" }, { path: "b.csv", min: 10 }]);

    const sizeLarge = dag.task("size_large", sizeIfLarge);
    const large = sizeLarge.expand({ path: files });
    const summarizeLarge = dag.task("summarize_large", summarizeSizes);
    summarizeLarge({ sizes: large });

    const measureTrimmed = dag.task("measure_trimmed", measure);
    const trimmed = files.map((path) => path.trim());
    measureTrimmed.partial({ bucket: "raw" }).expand({ path: trimmed });

    const pair = dag.task("pair", async (_: { p: [string | null, number | null] }) => undefined);
    const padded = files.zip(sizes, { padding: null });
    pair.expand({ p: padded });

    const measureBoth = dag.task("measure_both", measure);
    const allFiles = files.concat(otherFiles);
    measureBoth.partial({ bucket: "raw" }).expand({ path: allFiles });

    const hasFiles = async ({ files: paths }: { files: string[] }) => paths.length > 0;
    const gate = dag.if(hasFiles, { files }, { taskId: "has_files" });
    gate.then(sizes);

    const cleanup = dag.task("cleanup", async () => {});
    const cleaned = cleanup();
    sizes.before(cleaned);
    return dag;
  }

  it("compiles, and reads as a Dag whose mapped tasks are all written as mapped", () => {
    const dag = declareExample();

    finalizeDag(dag);
    const tasks = tasksOf(dag);

    const mapped = Object.entries(tasks)
      .filter(([, task]) => task["_is_mapped"] === true)
      .map(([id]) => id);
    expect(mapped).toEqual([
      "measure_file",
      "measure_grid",
      "audit",
      "tag",
      "report",
      "measure_kwargs",
      "measure_some",
      "size_some",
      "size_large",
      "measure_trimmed",
      "pair",
      "measure_both",
    ]);
    expect(tasks["summarize"]!["_arg_bindings"]).toEqual([
      { name: "sizes", kind: "sequence", task_id: "measure_file" },
    ]);
    expect(tasks["summarize_large"]!["_arg_bindings"]).toEqual([
      { name: "sizes", kind: "sequence", task_id: "size_large" },
    ]);
    expect(tasks["report"]!["_arg_bindings"]).toEqual([
      { name: "sizes", kind: "param" },
      { name: "format", kind: "param" },
    ]);
    expect(tasks["has_files"]!["downstream_task_ids"]).toContain("measure_file");
    expect(tasks["measure_file"]!["downstream_task_ids"]).toEqual(
      expect.arrayContaining(["audit", "cleanup", "pair", "report", "summarize"]),
    );
  });
});
