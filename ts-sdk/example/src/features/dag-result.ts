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

// Dag result tasks in both authoring modes.
//
// `ts_dag_result` marks `total` and `labels` with `returnsDagResult`, so the Dag run's `/wait` answer holds
// their values and leaves out `extract` and `audit`. `total` also writes an extra XCom, which is flagged but
// never returned. `ts_dag_result_mapped` marks a mapped task, whose result is a list.
// `ts_dag_result_stub` is a Python Dag whose `@result` stub task runs the handler at the end of the file.

import { Bundle, Dag, getClient, TaskHandler } from "@apache-airflow/ts-sdk";

export const dag = new Dag("ts_dag_result", {
  catchup: false,
  tags: ["typescript", "dag-result"],
  queue: "typescript",
});

const extract = dag.task("extract", async (): Promise<number[]> => [3, 5, 8])();

dag.task(
  "total",
  async ({ rows }: { rows: number[] }) => {
    await getClient().setXCom({ key: "debug_sum", value: rows.length });
    return rows.reduce((sum, row) => sum + row, 0);
  },
  { returnsDagResult: true },
)({ rows: extract });

dag.task("labels", async ({ rows }: { rows: number[] }) => ({ count: rows.length }), {
  returnsDagResult: true,
})({ rows: extract });

dag.task("audit", async () => "audited")();

export const mapped = new Dag("ts_dag_result_mapped", {
  catchup: false,
  tags: ["typescript", "dag-result"],
  queue: "typescript",
});

const numbers = mapped.task("numbers", async (): Promise<number[]> => [3, 5, 8])();
mapped
  .task("square", async ({ n }: { n: number }) => n * n, { returnsDagResult: true })
  .expand({ n: numbers });

const bundle = new Bundle(dag, mapped);
bundle.register(new TaskHandler("ts_dag_result_stub", "summarize", async () => ({ ok: true })));
await bundle.serve();
