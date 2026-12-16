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

// Dag params and the task context.
//
// `ts_params_context` declares Dag and task params, and its tasks read what the context holds:
// `show_context` the task instance as `ti` and the Dag run, `show_params` and `typed_limit` the resolved
// params, and `prev_and_note` the previous successful Dag run and the Dag run note. The Dag also sets owner
// links, access control and the run types it accepts, and `show_params` sets an executor config.
// `ts_params_allowed_run_types` accepts scheduled runs only.
// `ts_params_context_stub` is a Python Dag whose `stub_params` task runs the handler at the end of the file.

import { Bundle, Dag, getClient, getContext, getParams, TaskHandler } from "@apache-airflow/ts-sdk";

interface ReportParams {
  region: "us" | "eu";
  days: number;
  owner: string;
  dryRun: boolean;
  limit: number;
}

export const dag = new Dag("ts_params_context", {
  catchup: false,
  tags: ["typescript", "params-context"],
  description: "Reads the task instance, the Dag run and the params from the task context.",
  queue: "typescript",
  ownerLinks: {
    airflow: "https://airflow.apache.org",
    "data-team": "https://example.com/data-team",
  },
  accessControl: { viewers: { DAGs: ["can_read"], "DAG Runs": ["can_read"] } },
  allowedRunTypes: ["manual", "scheduled"],
  rerunWithLatestVersion: true,
  params: {
    region: { value: "us", schema: { enum: ["us", "eu"] } },
    days: { value: 7, description: "Days to report", schema: { type: "integer", minimum: 1 } },
    owner: { required: true, schema: { type: "string" } },
    note: { value: null },
  },
});

dag.task(
  "show_context",
  async () => {
    const { ti, dagRun } = getContext();
    return {
      dagId: ti.dagId,
      runId: ti.runId,
      taskId: ti.taskId,
      mapIndex: ti.mapIndex,
      tryNumber: ti.tryNumber,
      maxTries: ti.maxTries,
      startDate: ti.startDate.toISOString(),
      runType: dagRun.runType,
      clearNumber: dagRun.clearNumber,
      partitionKey: dagRun.partitionKey,
      partitionDate: dagRun.partitionDate?.toISOString() ?? null,
      triggeringUserName: dagRun.triggeringUserName,
      dagRunStartDate: dagRun.startDate?.toISOString() ?? null,
      sameRun: dagRun === ti.dagRun,
      frozen: Object.isFrozen(ti) && Object.isFrozen(dagRun),
    };
  },
  { retries: 2 },
)();

// The task's own param shadows the Dag's region.
dag.task(
  "show_params",
  async () => ({ ...getParams<ReportParams>(), viaCtx: getContext().ti.params["days"] }),
  {
    owner: "data-team",
    params: { dryRun: { value: false }, region: { value: "eu" } },
    executorConfig: { resources: { cpu: 2 }, labels: ["a", "b"] },
  },
)();

dag.task("typed_limit", async () => getParams<ReportParams>().limit, {
  params: { limit: { value: 5, schema: { type: "integer" } } },
})();

dag.task("prev_and_note", async () => {
  const { ti, dagRun } = getContext();
  const previous = await getClient().getPreviousSuccessfulDagRun();
  const requested = ti.params["note"];
  await getClient().setDagRunNote(
    typeof requested === "string" ? requested : `first=${previous === null}`,
  );
  return {
    previousStart: previous?.startDate?.toISOString() ?? null,
    previousEnd: previous?.endDate?.toISOString() ?? null,
    previousIntervalEnd: previous?.dataIntervalEnd?.toISOString() ?? null,
    noteAtStart: dagRun.note,
  };
})();

const scheduledOnly = new Dag("ts_params_allowed_run_types", {
  catchup: false,
  tags: ["typescript", "params-context"],
  queue: "typescript",
  allowedRunTypes: ["scheduled"],
});

scheduledOnly.task("only_scheduled", async () => "ran")();

async function stubParams() {
  return getParams();
}

const bundle = new Bundle();
bundle.register(
  dag,
  scheduledOnly,
  new TaskHandler("ts_params_context_stub", "stub_params", stubParams),
);
await bundle.serve();
