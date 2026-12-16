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

// Setup and teardown tasks in both authoring modes.
//
// The `ts_setup_teardown_*` Dags are Dag definitions around one cluster: `create_cluster` is a setup,
// `delete_cluster` a teardown that runs after `run_query`, and each variant breaks one part of it.
// `ts_setup_teardown_group` and `ts_setup_teardown_group_teardown_fails` hold the same trio in a task
// group, and `ts_setup_teardown_two_teardowns` chains two teardowns in one.
// `ts_setup_teardown_stub` is a Python Dag whose `@setup` and `@teardown` stub tasks run the
// handlers at the end of the file.
// Every handler logs a `[setup-teardown]` line, so the task logs show the order.

import { Bundle, Dag, TaskHandler, getClient, getContext } from "@apache-airflow/ts-sdk";

const log = (message: string) => console.log(`[setup-teardown] ${message}`);

async function createCluster(): Promise<string> {
  log("create_cluster");
  return "cluster-1";
}

async function runQuery({ clusterId }: { clusterId: string }): Promise<number> {
  log(`run_query on ${clusterId}`);
  return 42;
}

async function deleteCluster({ clusterId }: { clusterId: string }): Promise<void> {
  log(`delete_cluster ${clusterId}`);
  const { dagId, runId } = getContext().ti;
  await getClient().setVariable(`${dagId}_deleted`, runId);
}

interface Failures {
  readonly setup?: boolean;
  readonly query?: boolean;
  readonly teardown?: boolean;
  readonly failsRun?: boolean;
}

function clusterDag(dagId: string, fails: Failures): Dag {
  const dag = new Dag(dagId, {
    catchup: false,
    tags: ["typescript", "setup-teardown"],
    queue: "typescript",
  });
  const create = dag.setup("create_cluster", async (): Promise<string> => {
    if (fails.setup) throw new Error("cluster did not start");
    return createCluster();
  });
  const query = dag.task("run_query", async (args: { clusterId: string }) => {
    if (fails.query) throw new Error("query failed");
    return runQuery(args);
  });
  const report = dag.task("report", async ({ rows }: { rows: number }) => rows);
  const teardown = dag.teardown(
    "delete_cluster",
    async (args: { clusterId: string }) => {
      if (fails.teardown) throw new Error("cluster stuck");
      await deleteCluster(args);
    },
    { onFailureFailDagrun: fails.failsRun === true },
  );

  const clusterId = create();
  const rows = query({ clusterId });
  report({ rows });
  teardown({ clusterId }).after(rows);
  return dag;
}

export const okDag = clusterDag("ts_setup_teardown_ok", {});
export const queryFailsDag = clusterDag("ts_setup_teardown_query_fails", { query: true });
export const setupFailsDag = clusterDag("ts_setup_teardown_setup_fails", { setup: true });
export const teardownIgnoredDag = clusterDag("ts_setup_teardown_teardown_ignored", {
  teardown: true,
});
export const teardownFailsRunDag = clusterDag("ts_setup_teardown_teardown_fails_run", {
  teardown: true,
  failsRun: true,
});

function groupJobDag(dagId: string, failTeardown: boolean): Dag {
  const dag = new Dag(dagId, {
    catchup: false,
    tags: ["typescript", "setup-teardown"],
    queue: "typescript",
  });
  const job = dag.taskGroup("job");
  const cluster = job.setup("create_cluster", createCluster)();
  const query = job.task("run_query", async ({ clusterId }: { clusterId: string }) => {
    log(`run_query on ${clusterId}`);
    return `ran on ${clusterId}`;
  })({ clusterId: cluster });
  job
    .teardown("delete_cluster", async ({ clusterId }: { clusterId: string }) => {
      if (failTeardown) throw new Error("cluster stuck");
      log(`delete_cluster ${clusterId}`);
    })({ clusterId: cluster })
    .after(query);
  job.before(dag.task("report", async () => "done")());
  return dag;
}

// `report` follows the group's work task, so it runs even when the teardown fails.
export const groupDag = groupJobDag("ts_setup_teardown_group", false);
export const groupTeardownFailsDag = groupJobDag("ts_setup_teardown_group_teardown_fails", true);

// Two work tasks and two chained teardowns in one group: the group's leaves are `extract`, found
// through `delete_a`, and `load`, so `report` follows both and never a teardown.
export const twoTeardownsDag = new Dag("ts_setup_teardown_two_teardowns", {
  catchup: false,
  tags: ["typescript", "setup-teardown"],
  queue: "typescript",
});
const pipeline = twoTeardownsDag.taskGroup("job");
const pipelineCluster = pipeline.setup("create", createCluster)();
const extracted = pipeline.task("extract", async ({ clusterId }: { clusterId: string }) => {
  log(`extract on ${clusterId}`);
  return 3;
})({ clusterId: pipelineCluster });
const loaded = pipeline.task("load", async ({ clusterId }: { clusterId: string }) => {
  log(`load on ${clusterId}`);
  return 4;
})({ clusterId: pipelineCluster });
const deletedA = pipeline
  .teardown("delete_a", async ({ clusterId }: { clusterId: string }) => {
    log(`delete_a ${clusterId}`);
  })({ clusterId: pipelineCluster })
  .after(extracted);
pipeline
  .teardown("delete_b", async ({ clusterId }: { clusterId: string }) => {
    log(`delete_b ${clusterId}`);
  })({ clusterId: pipelineCluster })
  .after(deletedA, loaded);
pipeline.before(twoTeardownsDag.task("report", async () => "done")());

const STUB_DAG_ID = "ts_setup_teardown_stub";

const bundle = new Bundle(
  okDag,
  queryFailsDag,
  setupFailsDag,
  teardownIgnoredDag,
  teardownFailsRunDag,
  groupDag,
  groupTeardownFailsDag,
  twoTeardownsDag,
);
bundle.register(
  new TaskHandler(STUB_DAG_ID, "create_cluster", createCluster),
  new TaskHandler(STUB_DAG_ID, "run_query", runQuery),
  new TaskHandler(STUB_DAG_ID, "delete_cluster", deleteCluster),
);
await bundle.serve();
