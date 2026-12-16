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

// Task mapping in a Dag definition.
//
// `ts_mapped_tasks` has one task for each form of `expand`, `expandKwargs`, `partial`, `map`, `zip` and
// `concat`, a mapped task that skips an element, and a reduce over a mapped task. `ts_mapped_tasks_failures`
// has instances that end before their handler runs. `ts_mapped_tasks_chain` zips a `concat()` and
// concatenates a `zip()`. `ts_mapped_tasks_loop` maps tasks inside the body of a task loop.
// `ts_mapped_tasks_stub`, a Python Dag, maps `@task.stub` tasks; its handlers are in `mapped-stubs.ts`.

import {
  Bundle,
  Dag,
  getClient,
  getContext,
  getLoop,
  SkipError,
  type LoopDecision,
  type XComSequence,
} from "@apache-airflow/ts-sdk";

export const dag = new Dag("ts_mapped_tasks", {
  catchup: false,
  tags: ["typescript", "mapping"],
  queue: "typescript",
});

const files = dag.task("list_files", async (): Promise<string[]> => [" a.csv", "bb.csv "])();
const otherFiles = dag.task("list_other_files", async (): Promise<string[]> => ["c.csv"])();
const sizes = dag.task("list_sizes", async (): Promise<number[]> => [10])();
const trim = (path: string) => path.trim();

const measured = dag
  .task("measure", async ({ path, bucket }: { path: string; bucket: string }) => {
    await getClient().setRenderedMapIndex(path);
    return path.length + bucket.length;
  })
  .partial({ bucket: "raw" })
  .expand({ path: files.map(trim) });

dag
  .task("picky", async ({ path }: { path: string }) => path)
  .expand({
    path: files.concat(otherFiles).map((path) => {
      if (path === "c.csv") throw new SkipError("c.csv is not wanted");
      return path.trim();
    }),
  });

dag
  .task(
    "grid",
    async ({ x, y }: { x: number; y: string }) => `${y}${x}/${getContext().ti.expandedTiCount}`,
  )
  .expand({ x: [1, 2], y: ["a", "b"] });

dag
  .task("tag", async ({ entry }: { entry: [string, string] }) => entry.join("="))
  .expand({ entry: { env: "prod", team: "data" } });

dag
  .task(
    "pair",
    async ({ p }: { p: [string | null, number | null] }) => `${p[0]?.trim()}:${String(p[1])}`,
  )
  .expand({ p: files.zip(sizes, { padding: null }) });

dag
  .task("sized", async ({ path, min = 5 }: { path: string; min?: number }) => path.length >= min)
  .expandKwargs([{ path: "a.csv" }, { path: "bb.csv", min: 10 }]);

dag
  .task("locate", async ({ path, bucket }: { path: string; bucket: string }) => `${bucket}/${path}`)
  .partial({ bucket: "raw" })
  .expandKwargs(files.map((path) => ({ path: path.trim() })));

dag.task("audit", async ({ size }: { size: number }) => size * 2).expand({ size: measured });

dag.task("unmapped_context", async () => {
  await getClient().setRenderedMapIndex("solo");
  return String(getContext().ti.expandedTiCount);
})();

const nulls = dag.task("nulls", async (): Promise<(string | null)[]> => ["x", null, "y"])();
dag.task("show_null", async ({ v }: { v: string | null }) => String(v)).expand({ v: nulls });

dag.task("summarize", async ({ sizes: all }: { sizes: XComSequence<number> }) => {
  const values: number[] = [];
  for await (const size of all) values.push(size);
  return {
    count: await all.length(),
    total: values.reduce((a, b) => a + b, 0),
    last: await all.at(-1),
  };
})({ sizes: measured });

// Instances that end before their handler runs: a `map` function that throws, a dict that sets what
// `partial` already set, a `map` function that returns a promise, and items that are not dicts.
export const failures = new Dag("ts_mapped_tasks_failures", {
  catchup: false,
  tags: ["typescript", "mapping"],
  queue: "typescript",
});

const numbers = failures.task("numbers", async (): Promise<number[]> => [1, 2])();

failures
  .task("boom", async ({ n }: { n: number }) => n, { retries: 1, retryDelay: 1 })
  .expand({
    n: numbers.map((n) => {
      if (n === 2) throw new Error("bad element 2");
      return n;
    }),
  });

failures
  .task("conflict", async ({ bucket, n }: { bucket: string; n: number }) => `${bucket}${n}`, {
    retries: 2,
    retryDelay: 1,
  })
  .partial({ bucket: "raw" })
  .expandKwargs(numbers.map((n) => ({ bucket: "other", n })));

failures
  .task("async_map", async ({ n }: { n: number }) => n, { retries: 2, retryDelay: 1 })
  .expand({ n: numbers.map(((n: number) => Promise.resolve(n)) as never) });

// The compiler refuses numbers as `expandKwargs` items, so the cast lets the sidecar report them.
failures
  .task("bad_items", async ({ n }: { n: number }) => n, { retries: 1, retryDelay: 1 })
  .expandKwargs(numbers as never);

// A `concat()` that is zipped and a `zip()` that is concatenated. Padded, each gives three instances.
// Without padding, the zip stops at the shortest source and gives one.
export const chain = new Dag("ts_mapped_tasks_chain", {
  catchup: false,
  tags: ["typescript", "mapping"],
  queue: "typescript",
});

const names = chain.task("list_names", async (): Promise<string[]> => [" a.csv", "bb.csv "])();
const moreNames = chain.task("list_more_names", async (): Promise<string[]> => ["c.csv"])();
const lengths = chain.task("list_lengths", async (): Promise<number[]> => [10])();
const extra = chain.task("list_extra", async (): Promise<[string, number][]> => [["d.csv", 3]])();

const describePair = async ({ p }: { p: [string | null, number | null] }) =>
  `${p[0]?.trim()}:${String(p[1])}`;

chain
  .task("zip_of_concat", describePair)
  .expand({ p: names.concat(moreNames).zip(lengths, { padding: null }) });

chain
  .task("concat_of_zip", describePair)
  .expand({ p: names.zip(lengths, { padding: null }).concat(extra) });

chain
  .task("shortest", async ({ p }: { p: [string, number] }) => `${p[0].trim()}:${p[1]}`)
  .expand({ p: names.concat(moreNames).zip(lengths) });

chain
  .task("labelled", async ({ label }: { label: string }) => label)
  .expand({
    label: names
      .zip(lengths, { padding: null })
      .concat(extra)
      .map(([name, size]) => `${name?.trim()}=${size ?? 0}`),
  });

// A mapped task in a loop body expands once per iteration. `rounds` runs three times, and `collect`
// reads every instance of every iteration, ordered by iteration and then map index. `grow` ends in
// a mapped task, so its gate and `getPrevious()` read an iteration's instances as a sequence.
export const loopDag = new Dag("ts_mapped_tasks_loop", {
  catchup: false,
  tags: ["typescript", "mapping", "loop"],
  queue: "typescript",
});

const rounds = loopDag.taskGroup("rounds");
const produce = rounds.task("produce", async (): Promise<number[]> => {
  const { index } = await getLoop();
  return [index, index * 10];
})();
const double = rounds.task("double", async ({ n }: { n: number }) => n * 2).expand({ n: produce });
const everyRound = rounds.loop({ maxIterations: 3 });
loopDag.task("collect", async ({ values }: { values: XComSequence<number> }) => ({
  count: await values.length(),
  values: await values.slice(),
}))({ values: everyRound.all(double) });

const grow = loopDag.taskGroup("grow");
const seeds = grow.task("seed", async (): Promise<number[]> => [1, 2])();
const step = grow
  .task("step", async ({ n }: { n: number }) => {
    const { index, getPrevious } = await getLoop();
    const previous = getPrevious<XComSequence<number>>();
    const base = previous === null ? 1 : await previous.at(-1);
    console.log(`iteration ${index} instance ${getContext().ti.mapIndex}: ${base} * ${n + 1}`);
    return base * (n + 1);
  })
  .expand({ n: seeds });
async function bigEnough({ values }: { values: XComSequence<number> }): Promise<LoopDecision> {
  const last = await values.at(-1);
  return { stop: last >= 100, reason: `last instance ${last}` };
}
const growth = grow.loop(bigEnough, { values: step }, { maxIterations: 6 });
growth.after(everyRound);
loopDag.task("history", async ({ values }: { values: XComSequence<number> }) => ({
  count: await values.length(),
  values: await values.slice(),
}))({ values: growth.all(step) });

const bundle = new Bundle(dag, failures, chain, loopDag);
await bundle.serve();
