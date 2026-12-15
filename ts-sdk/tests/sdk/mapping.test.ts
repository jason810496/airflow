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

import type { TaskClient } from "../../src/sdk/client.js";
import {
  Dag,
  finalizeDag,
  getDagOrderEdges,
  getDagTaskInputs,
  getDagTaskMappings,
  getDagTaskRecords,
  Label,
  type TaskRef,
} from "../../src/sdk/dag.js";
import {
  getMapFunctions,
  getSourceNode,
  isMappedTaskRef,
  type MappedTaskRef,
  type MapSource,
  type SourceNode,
  type ZipConcatSource,
  type ZipSource,
} from "../../src/sdk/mapping.js";
import { SkipError } from "../../src/sdk/skip.js";
import { runInTaskScope, type TaskContext } from "../../src/sdk/task.js";
import { triggerDagRun } from "../../src/sdk/trigger-dag-run.js";
import type { XComSequence } from "../../src/sdk/xcom-sequence.js";

/** A source tree as plain data: a task id for a reference, otherwise what the node wraps. */
function shapeOf(node: SourceNode): unknown {
  switch (node.kind) {
    case "ref":
      return node.taskId;
    case "map":
      return { map: shapeOf(node.arg), fns: node.fns };
    case "zip":
      return {
        zip: node.args.map(shapeOf),
        ...(node.padding === undefined ? {} : { padding: node.padding.value }),
      };
    case "concat":
      return { concat: node.args.map(shapeOf) };
  }
}

const shape = (source: unknown) => shapeOf(getSourceNode(source)!);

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
  it("records the call, and hands back a mapped task's reference", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });

    expectTypeOf(sizes).toEqualTypeOf<MappedTaskRef<number>>();
    expect(isMappedTaskRef(sizes)).toBe(true);
    expect(sizes).toMatchObject({ dagId: "mapping", taskId: "measure" });
    const mapping = getDagTaskMappings(dag).get("measure")!;
    expect(mapping.partial).toEqual({ bucket: "raw" });
    expect(Object.keys(mapping.expand!)).toEqual(["path"]);
    expect(mapping.expand!["path"]).toBe(files);
    expect(mapping.expandKwargs).toBeUndefined();
    // The call also places the task, so it is not reported as never called.
    expect(getDagTaskInputs(dag).get("measure")).toEqual({ bucket: "raw" });
    expect(() => finalizeDag(dag)).not.toThrow();
  });

  it("expands without partial, in the order the keys were written", () => {
    const { dag, measure } = declare();
    measure.expand({ path: ["a.csv"], bucket: ["raw", "eu"] });

    const mapping = getDagTaskMappings(dag).get("measure")!;

    expect(mapping.partial).toEqual({});
    expect(mapping.expand).toEqual({ path: ["a.csv"], bucket: ["raw", "eu"] });
    expect(Object.keys(mapping.expand!)).toEqual(["path", "bucket"]);
  });

  it("expands over literal lists and records", () => {
    const dag = new Dag("literals");
    const tag = dag.task("tag", async ({ entry, n }: { entry: [string, string]; n: number }) => {
      void entry;
      return n;
    });
    tag.expand({ entry: { env: "prod", team: "data" }, n: [1, 2] });

    expect(getDagTaskMappings(dag).get("tag")!.expand).toEqual({
      entry: { env: "prod", team: "data" },
      n: [1, 2],
    });
  });

  it("records a partial that holds an upstream as an input of the task", () => {
    const { dag, files, measure } = declare();
    const bucket = dag.task("pick_bucket", async () => "raw")();
    measure.partial({ bucket }).expand({ path: files });

    expect(getDagTaskInputs(dag).get("measure")).toEqual({ bucket });
  });

  it("is a mapped task whatever the settings, which the record leaves alone", () => {
    const dag = new Dag("settings");
    const measure = dag.task("measure", async ({ path }: { path: string }) => path.length, {
      retries: 3,
      queue: "ts",
    });
    measure.expand({ path: ["a", "bb"] });

    expect(getDagTaskRecords(dag).get("measure")!.spec).toEqual({ retries: 3, queue: "ts" });
  });
});

describe("map, zip and concat", () => {
  it("records the tree a source reads, with map() as the outermost wrapper", () => {
    const { files, other } = declare();
    const trim = (path: string) => path.trim();
    const upper = (path: string) => path.toUpperCase();

    expect(shape(files)).toBe("list_files");
    expect(shape(files.map(trim))).toEqual({ map: "list_files", fns: [trim] });
    expect(shape(files.map(trim).map(upper))).toEqual({ map: "list_files", fns: [trim, upper] });
    expect(shape(files.concat(other).map(trim))).toEqual({
      map: { concat: ["list_files", "list_other"] },
      fns: [trim],
    });
    expect(shape(files.zip(other, { padding: null }))).toEqual({
      zip: ["list_files", "list_other"],
      padding: null,
    });
    expect(shape(files.zip(other))).toEqual({ zip: ["list_files", "list_other"] });
  });

  it("flattens chained concat() calls, and nests a concat() result given to another", () => {
    const { dag, files, other } = declare();
    const third = dag.task("list_third", async (): Promise<string[]> => [])();

    expect(shape(files.concat(other).concat(third))).toEqual({
      concat: ["list_files", "list_other", "list_third"],
    });
    expect(shape(files.concat(other.concat(third)))).toEqual({
      concat: ["list_files", { concat: ["list_other", "list_third"] }],
    });
  });

  it("zips a mapped task, and a concat() result", () => {
    const { files, other, measure } = declare();
    const sizes = measure.expand({ path: files, bucket: ["raw"] });

    expect(shape(files.zip(sizes, { padding: null }))).toEqual({
      zip: ["list_files", "measure"],
      padding: null,
    });
    expect(shape(files.zip(files.concat(other)))).toEqual({
      zip: ["list_files", { concat: ["list_files", "list_other"] }],
    });
    expect(shape(sizes.concat(sizes))).toEqual({ concat: ["measure", "measure"] });
  });

  it("zips a concat() result, and concatenates a zip() result", () => {
    const { dag, files, other } = declare();
    const sizes = dag.task("list_sizes", async (): Promise<number[]> => [])();
    const pairs = dag.task("list_pairs", async (): Promise<[string, number][]> => [])();
    const more = dag.task("more_pairs", async (): Promise<[string, number][]> => [])();

    expect(shape(files.concat(other).zip(sizes))).toEqual({
      zip: [{ concat: ["list_files", "list_other"] }, "list_sizes"],
    });
    expect(shape(files.concat(other).zip(sizes, { padding: null }))).toEqual({
      zip: [{ concat: ["list_files", "list_other"] }, "list_sizes"],
      padding: null,
    });
    expect(shape(files.zip(sizes).concat(pairs))).toEqual({
      concat: [{ zip: ["list_files", "list_sizes"] }, "list_pairs"],
    });
    expect(shape(files.zip(sizes, { padding: null }).concat(pairs).concat(more))).toEqual({
      concat: [{ zip: ["list_files", "list_sizes"], padding: null }, "list_pairs", "more_pairs"],
    });
    expect(
      shape(
        files
          .zip(sizes)
          .concat(pairs)
          .map(([name]) => name),
      ),
    ).toMatchObject({
      map: { concat: [{ zip: ["list_files", "list_sizes"] }, "list_pairs"] },
    });
  });

  it("goes into expand and expandKwargs as the source of the argument", () => {
    const { dag, files, other, measure } = declare();
    const toArgs = (path: string) => ({ path });
    measure.partial({ bucket: "raw" }).expandKwargs(files.map(toArgs));
    const pair = dag.task("pair", async (_: { p: [string, string] }) => undefined);
    pair.expand({ p: files.zip(other) });

    expect(shape(getDagTaskMappings(dag).get("measure")!.expandKwargs)).toEqual({
      map: "list_files",
      fns: [toArgs],
    });
    expect(shape(getDagTaskMappings(dag).get("pair")!.expand!["p"])).toEqual({
      zip: ["list_files", "list_other"],
    });
  });
});

describe("getMapFunctions", () => {
  it("gives the functions of the outermost map(), in call order", () => {
    const { files, other } = declare();
    const trim = (path: string) => path.trim();
    const upper = (path: string) => path.toUpperCase();

    expect(getMapFunctions(files.map(trim).map(upper))).toEqual([trim, upper]);
    expect(getMapFunctions(files.concat(other).map(trim))).toEqual([trim]);
  });

  it.each([
    ["a reference", () => declare().files],
    ["a concat() result", () => declare().files.concat(declare().other)],
    ["a literal list", () => ["a", "b"]],
    ["nothing", () => undefined],
  ])("gives none for %s", (_label, make) => {
    expect(getMapFunctions(make())).toEqual([]);
  });
});

describe("expandKwargs", () => {
  it("records a literal list of objects, and the partial beside it", () => {
    const { dag, measure } = declare();
    measure.partial({ bucket: "raw" }).expandKwargs([{ path: "a.csv" }, { path: "b.csv" }]);

    const mapping = getDagTaskMappings(dag).get("measure")!;

    expect(mapping.partial).toEqual({ bucket: "raw" });
    expect(mapping.expandKwargs).toEqual([{ path: "a.csv" }, { path: "b.csv" }]);
    expect(mapping.expand).toBeUndefined();
  });

  it("takes a task's reference as the source of the objects", () => {
    const { dag, files, measure } = declare();
    const rows = dag.task("rows", async (): Promise<{ path: string; bucket: string }[]> => [])();
    measure.expandKwargs(rows);

    expect(getDagTaskMappings(dag).get("measure")!.expandKwargs).toBe(rows);
    expect(files).toBeDefined();
  });

  it("fails a literal object that gives a key partial() already sets", () => {
    const { measure } = declare();

    expect(() =>
      measure
        .partial({ bucket: "raw" })
        .expandKwargs([{ path: "a" }, { path: "b", bucket: "eu" } as never]),
    ).toThrow(/expandKwargs\(\) of task "measure" gives "bucket", which partial\(\) already sets/);
  });
});

describe("a reduce", () => {
  it("reads a mapped task whole, as an input of the task that takes a sequence", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const summarize = dag.task("summarize", async ({ sizes }: { sizes: XComSequence<number> }) => {
      return sizes.length();
    });
    summarize({ sizes });

    expect(getDagTaskInputs(dag).get("summarize")).toEqual({ sizes });
  });

  it("is also a partial argument, beside an expanded one", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const report = dag.task(
      "report",
      async (_: { sizes: XComSequence<number>; format: string }) => undefined,
    );
    report.partial({ sizes }).expand({ format: ["csv", "pdf"] });

    expect(getDagTaskInputs(dag).get("report")).toEqual({ sizes });
  });

  it("must be the reference this Dag handed out", () => {
    const { dag } = declare();
    const summarize = dag.task("summarize", async (_: { sizes: XComSequence<number> }) => 1);
    const elsewhere = new Dag("elsewhere");
    const foreign = elsewhere
      .task("measure", async (_: { path: string }) => 1)
      .expand({ path: ["a"] });
    const twinDag = new Dag("mapping");
    const twin = twinDag.task("measure", async (_: { path: string }) => 1).expand({ path: ["a"] });

    expect(() => summarize({ sizes: foreign })).toThrow(/comes from Dag "elsewhere"/);
    expect(() => summarize({ sizes: twin as never })).toThrow(
      /was not returned by this Dag's "measure"/,
    );
  });
});

describe("refusals", () => {
  it("keeps map() outermost", () => {
    const { files } = declare();
    const mapped = files.map((path) => path) as unknown as TaskRef<string[]>;

    expect(() => files.zip(mapped)).toThrow(/not a map\(\) or zip\(\) result; call map\(\) last/);
    expect(() => files.concat(mapped)).toThrow(/not a map\(\) or zip\(\) result/);
  });

  it("keeps a zip() out of a zip()", () => {
    const { files, other } = declare();
    const zipped = files.zip(other) as unknown as TaskRef<string[]>;

    expect(() => files.zip(zipped)).toThrow(/not a map\(\) or zip\(\) result/);
  });

  it("keeps a zip() out of a zip() when a concat() carries it", () => {
    const { dag, files, other } = declare();
    const pairs = dag.task("list_pairs", async (): Promise<[string, string][]> => [])();
    const zipped = files.zip(other).concat(pairs);

    expect((files.zip(other) as { zip?: unknown }).zip).toBeUndefined();
    expect((zipped as { zip?: unknown }).zip).toBeUndefined();
    expect(() => files.zip(zipped as never)).toThrow(/zip\(\) inside it/);
    expect(() =>
      (files.concat(other) as unknown as TaskRef<string[]>).zip(zipped as never),
    ).toThrow(/zip\(\) inside it/);
  });

  it("takes no zip() result as a concat() source", () => {
    const { files, other } = declare();

    expect(() => files.concat(other.zip(files) as never)).toThrow(
      /not a map\(\) or zip\(\) result/,
    );
  });

  it("takes no async map callable, and no other kind of map callable", () => {
    const { files } = declare();
    // A compile error too: MapCallable rejects a callable returning a promise.
    const asyncCallable = (async (path: string) => path) as never;

    expect(() => files.map(asyncCallable)).toThrow(/cannot be async/);
    expect(() => files.map("trim" as never)).toThrow(/takes a function of one element/);
  });

  it("takes no undefined padding, and a zip of at least two sources", () => {
    const { files, other } = declare();

    expect(() => files.zip(other, { padding: undefined as never })).toThrow(/pad with null/);
    expect(() => (files.zip as (...others: unknown[]) => unknown)()).toThrow(
      /needs at least one other source/,
    );
    expect(() => (files.concat as (...others: unknown[]) => unknown)()).toThrow(
      /needs at least one other source/,
    );
    expect(() => files.zip([1] as never)).toThrow(
      /takes a task's reference or a concat\(\) result, not object/,
    );
  });

  it("calls a task once, mapped or not", () => {
    const { files, measure } = declare();
    measure.expand({ path: files, bucket: ["raw"] });

    expect(() => measure({ path: "a", bucket: "b" })).toThrow(/was already called/);
    expect(() => measure.expand({ path: files, bucket: ["raw"] })).toThrow(/was already called/);
  });

  it("calls a task plainly once, and then maps nothing", () => {
    const { measure } = declare();
    measure({ path: "a", bucket: "b" });

    expect(() => measure.partial({ bucket: "raw" }).expand({ path: ["a"] })).toThrow(
      /was already called/,
    );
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
      /receives a whole map\(\), zip\(\) or concat\(\) result; only an expand argument can use one/,
    );
    expect(() =>
      measure.partial({ bucket: files.concat(files) as never }).expand({ path: ["a"] }),
    ).toThrow(/Input "bucket" of task "measure" receives a whole map\(\), zip\(\) or concat\(\)/);
  });

  it("needs an argument to expand over", () => {
    const { measure } = declare();

    expect(() => measure.expand({} as never)).toThrow(/names no argument to expand over/);
  });

  it("takes one object for expand() and partial()", () => {
    const { files, measure } = declare();

    expect(() => measure.expand(files as never)).toThrow(/takes one object naming the arguments/);
    expect(() => measure.expand("path" as never)).toThrow(/takes one object naming the arguments/);
    expect(() => measure.partial(files as never)).toThrow(/takes one object naming its inputs/);
  });

  it("needs elements to expand over", () => {
    const { dag, measure } = declare();

    expect(() => measure.expand({ path: "a.csv" as never, bucket: ["raw"] })).toThrow(
      /has no elements to expand over/,
    );
    const kwargs = dag.task("kwargs", async (_: { path: string }) => 1);
    expect(() => kwargs.expandKwargs({ path: "a" } as never)).toThrow(
      /has no elements to expand over; give it a list of objects/,
    );
    expect(() => kwargs.expandKwargs([1, 2] as never)).toThrow(/has no elements to expand over/);
  });

  it("is not a literal inside an input", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const sink = dag.task("sink", async (_: { sizes: unknown }) => undefined);

    expect(() => sink({ sizes: [sizes] as never })).toThrow(/holds a reference to "measure"/);
  });

  it("is not a literal inside an expand source", () => {
    const { files, measure } = declare();

    expect(() => measure.expand({ path: [files] as never, bucket: ["raw"] })).toThrow(
      /holds a reference to "list_files" inside a literal value/,
    );
    expect(() => measure.expand({ path: [files.map((p) => p)] as never, bucket: ["raw"] })).toThrow(
      /holds a reference to "list_files" inside a literal value/,
    );
  });

  it("takes an upstream from another Dag object as no source", () => {
    const { measure } = declare();
    const { files } = declare();

    expect(() => measure.partial({ bucket: "raw" }).expand({ path: files })).toThrow(
      /was not returned by this Dag's "list_files"/,
    );
    const elsewhere = new Dag("elsewhere");
    const foreign = elsewhere.task("list_files", async (): Promise<string[]> => [])();
    expect(() => measure.partial({ bucket: "raw" }).expand({ path: foreign })).toThrow(
      /comes from Dag "elsewhere", not "mapping"/,
    );
  });

  it("maps no operator task", () => {
    const dag = new Dag("operators");
    const trigger = dag.task("trigger", triggerDagRun({ dagId: "downstream" }));
    // The types leave the three methods off an operator's factory, which plain JavaScript can still call.
    const mappable = trigger as unknown as Record<string, (inputs: unknown) => unknown>;

    for (const method of ["expand", "expandKwargs", "partial"]) {
      expect(() => mappable[method]!({ dagId: ["a"] })).toThrow(
        /Task "trigger" of Dag "operators" is a .* task, which cannot be mapped/,
      );
    }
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
    const sizedMapped = dag.task("sized_mapped", async (_: { path: string }) => 1, {
      triggerRule: "always",
    });

    expect(() => sized.expand({ path: files })).toThrow(/not allowed with trigger rule 'always'/);
    expect(() => sizedKwargs.expandKwargs(files.map((path) => ({ path })))).toThrow(
      /not allowed with trigger rule 'always'/,
    );
    expect(() => sizedKwargs.expandKwargs(files as never)).toThrow(
      /not allowed with trigger rule 'always'/,
    );
    const ids = dag.task("ids", async (_: { path: string }) => "x").expand({ path: ["a"] });
    expect(() => sizedMapped.expand({ path: ids })).toThrow(/trigger rule 'always'/);
  });

  it("allows triggerRule always where nothing upstream is expanded over", () => {
    const dag = new Dag("always_literal");
    const sized = dag.task("sized", async (_: { path: string }) => 1, { triggerRule: "always" });

    expect(() => sized.expand({ path: ["a", "b"] })).not.toThrow();
  });

  it("fails a spec that still sets mapIndexTemplate, naming setRenderedMapIndex", () => {
    const dag = new Dag("template");

    // @ts-expect-error the option is gone from TaskSpec; the runtime check is for plain JavaScript.
    expect(() => dag.task("sized", async () => 1, { mapIndexTemplate: "{{ x }}" })).toThrow(
      /mapIndexTemplate.*setRenderedMapIndex/,
    );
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
    expect(sizes.after(files)).toBe(sizes);
    notify.after(sizes);
    audit.after(Label.of("each").on(sizes));

    expect(getDagOrderEdges(dag)).toEqual(
      expect.arrayContaining([
        { upstream: "measure", downstream: "cleanup" },
        { upstream: "list_files", downstream: "measure" },
        { upstream: "measure", downstream: "notify" },
        { upstream: "measure", downstream: "audit", label: "each" },
      ]),
    );
  });

  it("must be the one this Dag handed out", () => {
    const { dag, files, measure } = declare();
    measure.partial({ bucket: "raw" }).expand({ path: files });
    const other = declare();
    const foreign = other.measure.partial({ bucket: "raw" }).expand({ path: other.files });
    const cleanup = dag.task("cleanup", async () => undefined)();

    expect(() => cleanup.after(foreign)).toThrow(/comes from Dag|did not hand out/);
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
    expect(getDagOrderEdges(dag)).toEqual(
      expect.arrayContaining([
        { upstream: "gate", downstream: "measure" },
        { upstream: "gate", downstream: "fallback" },
      ]),
    );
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

  it("takes each target once", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const branch = dag.switch(async () => sizes, undefined, { taskId: "pick" }).case(sizes);

    expect(() => branch.case(sizes)).toThrow(/lists "measure" twice/);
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
    const pair = dag.task("pair", async (_: { p: [string, string] }) => 1);
    const pairs = dag.task("pairs", async (): Promise<[string, string][]> => [])();
    const padded = dag.task("padded", async (_: { p: [string | null, number | null] }) => 1);
    const sized = dag.task("sized", async (): Promise<[string, number][]> => [])();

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
      // @ts-expect-error a zip() has no zip(), so a zip() never goes inside another
      files.zip(other).zip(files);
      // @ts-expect-error a concat() of a zip() has no zip(), which would put it inside a zip()
      files.zip(other).concat(pairs).zip(files);
      // @ts-expect-error a concat() of a zip() cannot be zipped
      files.zip(files.zip(other).concat(pairs));
      // @ts-expect-error a zip() takes only sources whose element is the pair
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
      // @ts-expect-error padding is a JSON value, which undefined is not
      files.zip(other, { padding: undefined });
      // Accepted: a reduce, where the argument is a sequence.
      reduce({ sizes });
      // Accepted: a source in an expand.
      measure.partial({ bucket: "raw" }).expand({ path: files.zip(other).map(([a]) => a) });
      // Accepted: concat() and zip() in either order.
      pair.expand({ p: files.concat(other).zip(other) });
      pair.expand({ p: files.zip(other).concat(pairs) });
      pair.expand({ p: files.zip(other).concat(pairs).concat(pairs) });
      // Accepted: sources that fit the padded pair, which may hold null.
      padded.expand({ p: files.zip(sizes, { padding: null }).concat(sized) });
      pair.expand({
        p: files
          .zip(other)
          .concat(pairs)
          .map(([a, b]) => [b, a] as [string, string]),
      });
      // Accepted: a mapped task, ordered against a task.
      sizes.before(total({ n: 1 }));
    };
    void compileOnly;

    expectTypeOf(sizes).toEqualTypeOf<MappedTaskRef<number>>();
    // A concat() result is a source a zip() takes, whose element it contributes.
    expectTypeOf(files.zip(files.concat(other))).toEqualTypeOf<ZipSource<[string, string]>>();
    expectTypeOf(files.concat(other).zip(other)).toEqualTypeOf<ZipSource<[string, string]>>();
    expectTypeOf(files.concat(other).zip(sizes, { padding: null })).toEqualTypeOf<
      ZipSource<[string | null, number | null]>
    >();
    expectTypeOf(files.zip(other).concat(pairs)).toEqualTypeOf<ZipConcatSource<[string, string]>>();
    expectTypeOf(files.zip(other).concat(pairs).concat(pairs)).toEqualTypeOf<
      ZipConcatSource<[string, string]>
    >();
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
    // A task that can return undefined maps over what it did return, and nothing else.
    const maybe = dag
      .task("maybe", async ({ path }: { path: string }) => (path ? path.length : undefined))
      .expand({ path: files });
    expectTypeOf(maybe).toEqualTypeOf<MappedTaskRef<number>>();
    const nullable = dag
      .task("nullable", async ({ path }: { path: string }): Promise<string | null> => path)
      .expand({ path: files });
    expectTypeOf(nullable).toEqualTypeOf<MappedTaskRef<string | null>>();
    expect(compileOnly).toBeTypeOf("function");
  });
});

describe("SkipError", () => {
  it("is an error with a default message", () => {
    expect(new SkipError()).toMatchObject({ name: "SkipError", message: "Skipped" });
    expect(new SkipError("not wanted")).toBeInstanceOf(Error);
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

  it("compiles, and reads as a Dag whose mapped tasks are all recorded as mapped", () => {
    const dag = declareExample();

    finalizeDag(dag);

    expect([...getDagTaskMappings(dag).keys()]).toEqual([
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
    const inputs = getDagTaskInputs(dag);
    expect(isMappedTaskRef(inputs.get("summarize")!["sizes"])).toBe(true);
    expect(isMappedTaskRef(inputs.get("summarize_large")!["sizes"])).toBe(true);
    expect(isMappedTaskRef(inputs.get("report")!["sizes"])).toBe(true);
    expect(getDagOrderEdges(dag)).toContainEqual({
      upstream: "has_files",
      downstream: "measure_file",
    });
  });
});
