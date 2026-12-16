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

// Task loops in both authoring modes.
//
// `ts_task_loop` and `ts_task_loop_capped` are Dag definitions. `ts_task_loop` runs Newton's method
// for the square root of two until its gate says the error is small, then runs a fixed-count loop;
// `report` sits outside the loop and reads every iteration of a body task as an `XComSequence`.
// `ts_task_loop_capped` has a gate that never says stop, so the loop fails at `maxIterations`, even
// though its gate may retry.
// `ts_task_loop_stub` is a Python Dag whose stub tasks run the handlers at the end of the
// file, with the gate written in Python.

import {
  Bundle,
  Dag,
  TaskHandler,
  getLoop,
  type LoopDecision,
  type XComSequence,
} from "@apache-airflow/ts-sdk";

type Metrics = { estimate: number; error: number };

async function newtonStep(): Promise<number> {
  const loop = await getLoop();
  console.log(`iteration ${loop.index} of ${loop.maxIterations}`);
  const estimate = loop.getPrevious<Metrics>()?.estimate ?? 1.0;
  return (estimate + 2.0 / estimate) / 2.0;
}

function measure({ estimate }: { estimate: number }): Metrics {
  return { estimate, error: Math.abs(estimate * estimate - 2) };
}

async function summarize({ history }: { history: XComSequence<Metrics> }) {
  const last = await history.at(-1);
  return {
    iterations: await history.length(),
    estimate: last.estimate,
    errors: (await history.slice()).map((metrics) => metrics.error),
  };
}

export const dag = new Dag("ts_task_loop", {
  catchup: false,
  tags: ["typescript", "loop"],
  queue: "typescript",
});

const refine = dag.taskGroup("refine");
const improve = refine.task("improve", newtonStep);
const evaluate = refine.task("evaluate", measure);

async function accurateEnough({ result }: { result: Metrics }): Promise<LoopDecision> {
  return { stop: result.error < 1e-6, reason: `error ${result.error.toExponential(1)}` };
}

const evaluated = evaluate({ estimate: improve() });
const refinement = refine.loop(accurateEnough, { result: evaluated }, { maxIterations: 10 });
dag.task("report", summarize)({ history: refinement.all(evaluated) });

const poll = dag.taskGroup("poll");
poll.task("tick", async () => ((await getLoop()).getPrevious<number>() ?? 0) + 1)();
poll.loop({ maxIterations: 3 }).after(refinement);

export const capped = new Dag("ts_task_loop_capped", {
  catchup: false,
  tags: ["typescript", "loop"],
  queue: "typescript",
});

async function neverEnough({ value }: { value: number }): Promise<LoopDecision> {
  return { stop: false, reason: `value ${value} is never enough` };
}

const stuck = capped.taskGroup("stuck");
const count = stuck.task("count", async () => (await getLoop()).index)();
stuck.loop(neverEnough, { value: count }, { maxIterations: 2, retries: 2 });

const STUB_DAG = "ts_task_loop_stub";

const bundle = new Bundle(dag, capped);
bundle.register(
  new TaskHandler(STUB_DAG, "refine.improve", newtonStep),
  new TaskHandler(STUB_DAG, "refine.evaluate", measure),
  new TaskHandler(STUB_DAG, "report", summarize),
);
await bundle.serve();
