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

import { serializeDag } from "../../src/coordinator/serde.js";
import { Dag, Label, finalizeDag, type TaskGroupRef } from "../../src/sdk/dag.js";
import { getDagDownstreamTaskIds } from "../../src/sdk/dag-graph.js";

type Json = Record<string, unknown>;

/** Each task's downstream task IDs, sorted, for the tasks that have any. */
function edgesOf(dag: Dag): Record<string, string[]> {
  finalizeDag(dag);
  const edges: Record<string, string[]> = {};
  for (const [taskId, downstream] of getDagDownstreamTaskIds(dag)) {
    if (downstream.size > 0) edges[taskId] = [...downstream].sort();
  }
  return edges;
}

function serialize(dag: Dag): Json {
  finalizeDag(dag);
  return serializeDag(dag, "", ".") as Json;
}

function groupObject(serialized: Json, groupId: string): Json {
  const root = serialized["task_group"] as Json;
  const [, group] = (root["children"] as Record<string, [string, Json]>)[groupId]!;
  return group;
}

const run = async () => 1;
const idle = async () => undefined;

/** A group with a setup, one work task fed by it, and a teardown that follows the work. */
function clusterGroup(dag: Dag | TaskGroupRef) {
  const create = dag.setup("create_cluster", async (): Promise<string> => "cluster-1")();
  const query = dag.task("run_query", async (_: { clusterId: string }) => 1)({ clusterId: create });
  dag
    .teardown("delete_cluster", async (_: { clusterId: string }) => {})({ clusterId: create })
    .after(query);
  return { create, query };
}

describe("the leaves of a task group with a teardown", () => {
  it("leaves from the work task and not from the teardown", () => {
    const dag = new Dag("ts_group_leaves");
    const job = dag.taskGroup("job");
    clusterGroup(job);
    job.before(dag.task("report", idle)());

    expect(edgesOf(dag)).toEqual({
      "job.create_cluster": ["job.delete_cluster", "job.run_query"],
      "job.run_query": ["job.delete_cluster", "report"],
    });
    expect(groupObject(serialize(dag), "job")["downstream_task_ids"]).toEqual(["report"]);
  });

  it("puts a labelled edge on the work task too", () => {
    const dag = new Dag("ts_group_leaves_label");
    const job = dag.taskGroup("job");
    clusterGroup(job);
    dag.task("report", idle)().after(Label.of("done").on(job));

    const edgeInfo = serialize(dag)["edge_info"] as Json;
    expect(edgeInfo["job.run_query"]).toEqual({ report: { label: "done" } });
    expect(edgeInfo).not.toHaveProperty("job.delete_cluster");
  });

  it("keeps a task that has no teardown among its group's leaves as before", () => {
    const dag = new Dag("ts_group_plain");
    const job = dag.taskGroup("job");
    const extract = job.task("extract", run)();
    job.task("load", async (_: { rows: number }) => {})({ rows: extract });
    job.before(dag.task("report", idle)());

    expect(edgesOf(dag)).toEqual({ "job.extract": ["job.load"], "job.load": ["report"] });
  });

  it("leaves from every work task that no other task of the group follows", () => {
    const dag = new Dag("ts_group_parallel");
    const job = dag.taskGroup("job");
    const create = job.setup("create", async () => "id")();
    const first = job.task("w1", async (_: { id: string }) => 1)({ id: create });
    const second = job.task("w2", async (_: { id: string }) => 1)({ id: create });
    const third = job.task("w3", async (_: { n: number }) => 1)({ n: first });
    job
      .teardown("delete", async (_: { id: string }) => {})({ id: create })
      .after(first, second, third);
    job.before(dag.task("report", idle)());

    const edges = edgesOf(dag);
    expect(edges["job.w1"]).toEqual(["job.delete", "job.w3"]);
    expect(edges["job.w2"]).toEqual(["job.delete", "report"]);
    expect(edges["job.w3"]).toEqual(["job.delete", "report"]);
    expect(edges).not.toHaveProperty("job.delete");
  });

  it("looks through a teardown upstream of another to the work task", () => {
    const dag = new Dag("ts_group_two_teardowns");
    const job = dag.taskGroup("job");
    const create = job.setup("create", async () => "id")();
    const work = job.task("work", async (_: { id: string }) => 1)({ id: create });
    const deleteA = job
      .teardown("delete_a", async (_: { id: string }) => {})({ id: create })
      .after(work);
    job
      .teardown("delete_b", async (_: { id: string }) => {})({ id: create })
      .after(deleteA);
    job.before(dag.task("report", idle)());

    const edges = edgesOf(dag);
    expect(edges["job.work"]).toEqual(["job.delete_a", "report"]);
    expect(edges["job.delete_a"]).toEqual(["job.delete_b"]);
    expect(edges).not.toHaveProperty("job.delete_b");
  });

  it("has no leaf when a setup only feeds a teardown, so an edge out draws nothing", () => {
    const dag = new Dag("ts_group_setup_only");
    const job = dag.taskGroup("job");
    const create = job.setup("create", async () => "id")();
    job.teardown("delete", async (_: { id: string }) => {})({ id: create });
    job.before(dag.task("report", idle)());

    expect(edgesOf(dag)).toEqual({ "job.create": ["job.delete"] });
    expect(groupObject(serialize(dag), "job")["downstream_task_ids"]).toEqual(["report"]);
  });

  it("steps over a group with no leaf, as it does over an empty group", () => {
    const dag = new Dag("ts_group_setup_only_between");
    const job = dag.taskGroup("job");
    const create = job.setup("create", async () => "id")();
    job.teardown("delete", async (_: { id: string }) => {})({ id: create });
    const seed = dag.task("seed", idle)();
    const report = dag.task("report", idle)();
    job.after(seed).before(report);

    expect(edgesOf(dag)).toEqual({
      seed: ["job.create", "report"],
      "job.create": ["job.delete"],
    });
  });

  it("does not leave from a teardown that has a task of its group after it", () => {
    const dag = new Dag("ts_group_after_teardown");
    const job = dag.taskGroup("job");
    const create = job.setup("create", async () => "id")();
    const query = job.task("run_query", async (_: { id: string }) => 1)({ id: create });
    const cleanup = job.teardown("cleanup", async (_: { id: string }) => {})({ id: create });
    cleanup.after(query);
    job.task("notify", idle)().after(cleanup);
    job.before(dag.task("report", idle)());

    const edges = edgesOf(dag);
    expect(edges["job.run_query"]).toEqual(["job.cleanup"]);
    expect(edges["job.cleanup"]).toEqual(["job.notify"]);
    expect(edges["job.notify"]).toEqual(["report"]);
  });

  it("finds the leaf of a group through the nested group that holds the teardown", () => {
    const dag = new Dag("ts_group_nested");
    const outer = dag.taskGroup("outer");
    const inner = outer.taskGroup("inner");
    const create = outer.setup("create", async () => "id")();
    const work = inner.task("run", async (_: { id: string }) => 1)({ id: create });
    inner
      .teardown("cleanup", async (_: { id: string }) => {})({ id: create })
      .after(work);
    dag.task("seed", idle)().before(outer);
    outer.before(dag.task("report", idle)());

    const edges = edgesOf(dag);
    expect(edges["seed"]).toEqual(["outer.create"]);
    expect(edges["outer.inner.run"]).toEqual(["outer.inner.cleanup", "report"]);
    expect(edges).not.toHaveProperty("outer.inner.cleanup");
  });

  it("joins one group to the next through the work task, not the teardown", () => {
    const dag = new Dag("ts_group_to_group");
    const first = dag.taskGroup("first");
    const second = dag.taskGroup("second");
    clusterGroup(first);
    second.task("start", idle)();
    first.before(second);

    const edges = edgesOf(dag);
    expect(edges["first.run_query"]).toEqual(["first.delete_cluster", "second.start"]);
    expect(edges).not.toHaveProperty("first.delete_cluster");
    expect(groupObject(serialize(dag), "first")["downstream_group_ids"]).toEqual(["second"]);
  });

  it("reaches a setup first when an edge goes into the group", () => {
    const dag = new Dag("ts_group_roots");
    const job = dag.taskGroup("job");
    clusterGroup(job);
    job.after(dag.task("seed", idle)());

    expect(edgesOf(dag)["seed"]).toEqual(["job.create_cluster"]);
  });

  it("leaves a group that holds a loop through the loop's gate, ahead of its teardown", () => {
    const dag = new Dag("ts_group_loop");
    const outer = dag.taskGroup("outer");
    const poll = outer.taskGroup("poll");
    const create = outer.setup("create", async () => "id")();
    poll.task("check", async (_: { id: string }) => 1)({ id: create });
    const loop = poll.loop({ maxIterations: 3 });
    outer
      .teardown("delete", async (_: { id: string }) => {})({ id: create })
      .after(loop);
    outer.before(dag.task("report", idle)());

    const edges = edgesOf(dag);
    expect(edges["outer.poll.__loop_gate"]).toEqual(["outer.delete", "report"]);
    expect(edges).not.toHaveProperty("outer.delete");
  });

  it("keeps a loop group's own leaf as its gate when the Dag has a teardown elsewhere", () => {
    const dag = new Dag("ts_loop_beside_teardown");
    clusterGroup(dag);
    const poll = dag.taskGroup("poll");
    poll.task("check", idle)();
    poll.loop({ maxIterations: 2 }).before(dag.task("after", idle)());

    const edges = edgesOf(dag);
    expect(edges["poll.check"]).toEqual(["poll.__loop_gate"]);
    expect(edges["poll.__loop_gate"]).toEqual(["after"]);
  });
});
