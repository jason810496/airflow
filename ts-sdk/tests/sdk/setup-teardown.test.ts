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

import { describe, expect, expectTypeOf, it } from "vitest";

import { serializeDag } from "../../src/coordinator/serde.js";
import {
  Dag,
  finalizeDag,
  getDagTaskRecords,
  type LoopOptions,
  type TaskFactory,
  type TaskOptions,
} from "../../src/sdk/dag.js";
import { BaseOperator } from "../../src/sdk/base-operator.js";
import { defineProviderOperator } from "../../src/sdk/operator-task.js";

class Idle extends BaseOperator<void, undefined> {
  execute(): undefined {
    return undefined;
  }
}

const IdleOperator = defineProviderOperator<void, undefined>(
  { module: "my_company.operators", className: "IdleOperator", params: {} },
  Idle,
);

type Json = Record<string, unknown>;

function serialize(dag: Dag): Json {
  finalizeDag(dag);
  return serializeDag(dag, "", ".") as Json;
}

function serializedTasks(serialized: Json): Map<string, Json> {
  const tasks = serialized["tasks"] as { __var: Json }[];
  return new Map(tasks.map(({ __var: task }) => [task["task_id"] as string, task]));
}

function downstreamOf(task: Json | undefined): string[] {
  return (task?.["downstream_task_ids"] as string[] | undefined) ?? [];
}

/** The cluster Dag of ADR-0009: a setup, the work, and a teardown that reads the setup's result. */
function buildClusterDag(teardownOptions: TaskOptions = {}): Dag {
  const dag = new Dag("ts_cluster_job", { queue: "typescript" });
  const createCluster = dag.setup("create_cluster", async (): Promise<string> => "cluster-1");
  const runQuery = dag.task("run_query", async ({ clusterId }: { clusterId: string }) => {
    return clusterId.length;
  });
  const report = dag.task("report", async (_: { rows: number }) => {});
  const deleteCluster = dag.teardown(
    "delete_cluster",
    async (_: { clusterId: string }) => {},
    teardownOptions,
  );

  const clusterId = createCluster();
  const queried = runQuery({ clusterId });
  report({ rows: queried });
  deleteCluster({ clusterId }).after(queried);
  return dag;
}

describe("setup and teardown on a Dag", () => {
  it("serializes the role flags, and the teardown's trigger rule", () => {
    const tasks = serializedTasks(serialize(buildClusterDag()));

    expect(tasks.get("create_cluster")).toMatchObject({ is_setup: true });
    expect(tasks.get("create_cluster")).not.toHaveProperty("is_teardown");
    expect(tasks.get("create_cluster")).not.toHaveProperty("trigger_rule");

    expect(tasks.get("delete_cluster")).toMatchObject({
      is_teardown: true,
      trigger_rule: "all_done_setup_success",
    });
    expect(tasks.get("delete_cluster")).not.toHaveProperty("is_setup");
    expect(tasks.get("delete_cluster")).not.toHaveProperty("on_failure_fail_dagrun");

    for (const plain of ["run_query", "report"]) {
      expect(tasks.get(plain)).not.toHaveProperty("is_setup");
      expect(tasks.get(plain)).not.toHaveProperty("is_teardown");
      expect(tasks.get(plain)).not.toHaveProperty("trigger_rule");
    }
  });

  it("returns the factory task() does", () => {
    const dag = new Dag("ts_factory");
    const setup = dag.setup("s", async () => 1);
    const teardown = dag.teardown("t", async ({ n }: { n: number }) => n);

    expectTypeOf(setup).toEqualTypeOf<TaskFactory<void, number>>();
    expectTypeOf(teardown).toEqualTypeOf<TaskFactory<{ n: number }, number>>();
    expect(setup().taskId).toBe("s");
    expect(teardown({ n: 1 }).taskId).toBe("t");
  });

  it("records the role on the task and leaves a plain task without one", () => {
    const records = getDagTaskRecords(buildClusterDag());

    expect(records.get("create_cluster")?.role).toBe("setup");
    expect(records.get("delete_cluster")?.role).toBe("teardown");
    expect(records.get("run_query")?.role).toBeUndefined();
  });

  it("writes on_failure_fail_dagrun for a teardown that sets it", () => {
    const tasks = serializedTasks(serialize(buildClusterDag({ onFailureFailDagrun: true })));

    expect(tasks.get("delete_cluster")).toMatchObject({
      is_teardown: true,
      on_failure_fail_dagrun: true,
      trigger_rule: "all_done_setup_success",
    });
  });

  it("writes nothing for onFailureFailDagrun false, on any kind of task", () => {
    const dag = new Dag("ts_false");
    dag.task("plain", async () => {})();
    dag.setup("prepare", async () => {}, { onFailureFailDagrun: false })();
    dag.teardown("clean", async () => {}, { onFailureFailDagrun: false })();

    for (const task of serializedTasks(serialize(dag)).values()) {
      expect(task).not.toHaveProperty("on_failure_fail_dagrun");
    }
  });

  it.each([
    ["task", (dag: Dag, options: TaskOptions) => dag.task("x", async () => {}, options)],
    ["setup", (dag: Dag, options: TaskOptions) => dag.setup("x", async () => {}, options)],
  ])("rejects onFailureFailDagrun on %s(), as Python's setter does", (_verb, declare) => {
    const dag = new Dag("ts_not_teardown");

    expect(() => declare(dag, { onFailureFailDagrun: true })).toThrow(
      'Task "x" of Dag "ts_not_teardown" sets onFailureFailDagrun but is not a teardown; only teardown() accepts it',
    );
    expect(dag.taskIds).toEqual([]);
  });

  it("rejects onFailureFailDagrun on a task of a group, naming the prefixed id", () => {
    const group = new Dag("ts_not_teardown_group").taskGroup("job");

    expect(() => group.task("x", async () => {}, { onFailureFailDagrun: true })).toThrow(
      'Task "job.x" of Dag "ts_not_teardown_group" sets onFailureFailDagrun',
    );
  });

  it.each(["all_success", "all_done", "always", "all_done_setup_success"])(
    "rejects triggerRule %s on a teardown",
    (triggerRule) => {
      const dag = new Dag("ts_teardown_rule");

      expect(() =>
        dag.teardown("clean", async () => {}, { triggerRule: triggerRule as never }),
      ).toThrow(
        'Teardown "clean" of Dag "ts_teardown_rule" sets triggerRule; a teardown always runs with all_done_setup_success',
      );
    },
  );

  it("allows a triggerRule on a setup", () => {
    const dag = new Dag("ts_setup_rule");
    dag.setup("prepare", async () => {}, { triggerRule: "all_done" })();

    expect(serializedTasks(serialize(dag)).get("prepare")).toMatchObject({
      is_setup: true,
      trigger_rule: "all_done",
    });
  });

  it("keeps the spec's other options on a teardown", () => {
    const dag = new Dag("ts_teardown_options");
    dag.teardown("clean", async () => {}, { retries: 2, pool: "cleanup" })();

    expect(serializedTasks(serialize(dag)).get("clean")).toMatchObject({
      is_teardown: true,
      retries: 2,
      pool: "cleanup",
    });
  });

  it("leaves the options object the caller passed untouched", () => {
    const options: TaskOptions = { retries: 1 };
    new Dag("ts_untouched").teardown("clean", async () => {}, options)();

    expect(options).toEqual({ retries: 1 });
  });

  it("still reports a bad spec before the role rules", () => {
    const dag = new Dag("ts_bad_spec");

    expect(() => dag.setup("prepare", async () => {}, { nope: 1 } as never)).toThrow(
      'Unknown option "nope" in the spec for Dag "ts_bad_spec" task "prepare"',
    );
    expect(() => dag.teardown("clean", async () => {}, { triggerRule: "never" } as never)).toThrow(
      /triggerRule/,
    );
  });

  describe("task ids", () => {
    it("takes the id from the handler's name", () => {
      const dag = new Dag("ts_ids");
      dag.setup(async function create_cluster() {})();
      dag.teardown(async function delete_cluster() {})();

      expect(dag.taskIds).toEqual(["create_cluster", "delete_cluster"]);
    });

    it("takes the id from taskId in the options", () => {
      const dag = new Dag("ts_ids_option");
      dag.setup(async () => {}, { taskId: "create_cluster" })();
      dag.teardown(async () => {}, { taskId: "delete_cluster" })();

      expect(dag.taskIds).toEqual(["create_cluster", "delete_cluster"]);
    });

    it("rejects an id given twice, as task() does", () => {
      const dag = new Dag("ts_ids_twice");

      expect(() => dag.setup("a", async () => {}, { taskId: "b" })).toThrow(
        'Task "a" of Dag "ts_ids_twice" also carries taskId "b"',
      );
    });

    it("shares one id namespace with the Dag's other tasks", () => {
      const dag = new Dag("ts_ids_clash");
      dag.task("work", async () => {});

      expect(() => dag.teardown("work", async () => {})).toThrow(/work/);
    });
  });

  describe("pairing", () => {
    it("draws the data edge from the setup to a teardown that reads its result", () => {
      const tasks = serializedTasks(serialize(buildClusterDag()));

      expect(downstreamOf(tasks.get("create_cluster"))).toEqual(["delete_cluster", "run_query"]);
    });

    it("draws the order edge from the work to a teardown that runs after it", () => {
      const tasks = serializedTasks(serialize(buildClusterDag()));

      expect(downstreamOf(tasks.get("run_query"))).toEqual(["delete_cluster", "report"]);
      expect(downstreamOf(tasks.get("report"))).toEqual([]);
      expect(downstreamOf(tasks.get("delete_cluster"))).toEqual([]);
    });

    it("pairs a teardown with a setup through an order-only edge", () => {
      const dag = new Dag("ts_order_only");
      const prepare = dag.setup("prepare", async () => {})();
      const work = dag.task("work", async () => {})();
      const clean = dag.teardown("clean", async () => {})();
      work.after(prepare);
      clean.after(work, prepare);

      const tasks = serializedTasks(serialize(dag));
      expect(downstreamOf(tasks.get("prepare"))).toEqual(["clean", "work"]);
      expect(downstreamOf(tasks.get("work"))).toEqual(["clean"]);
    });
  });

  describe("mapping", () => {
    it.each(["setup", "teardown"] as const)("cannot map a %s task", (verb) => {
      const dag = new Dag("ts_mapped_role");
      const declared = dag[verb]("x", async ({ n }: { n: number }) => n);

      expect(() => declared.expand({ n: [1, 2] })).toThrow(
        `Task "x" of Dag "ts_mapped_role" is a ${verb} task, which cannot be mapped`,
      );
      expect(() => declared.partial({})).toThrow("is a " + verb + " task, which cannot be mapped");
      expect(() => declared.expandKwargs([{ n: 1 }])).toThrow(
        "is a " + verb + " task, which cannot be mapped",
      );
    });
  });

  describe("operators", () => {
    it("takes a handler, not an operator", () => {
      const dag = new Dag("ts_role_operator");
      const op = IdleOperator();

      expect(() => dag.setup("x", op as never)).toThrow(
        'Task "x" of Dag "ts_role_operator" is declared with setup(), which takes a handler',
      );
      expect(() => dag.teardown("y", op as never)).toThrow(
        'Task "y" of Dag "ts_role_operator" is declared with teardown(), which takes a handler',
      );
    });
  });

  describe("loops", () => {
    it("keeps onFailureFailDagrun off a loop's options", () => {
      expectTypeOf<LoopOptions>().not.toHaveProperty("onFailureFailDagrun");
    });

    it("rejects onFailureFailDagrun on a loop's gate when loop() is called", () => {
      const group = new Dag("ts_loop_gate").taskGroup("g");
      group.task("leaf", async () => 1)();

      expect(() => group.loop({ maxIterations: 2, onFailureFailDagrun: true } as never)).toThrow(
        'Task "g.__loop_gate" of Dag "ts_loop_gate" sets onFailureFailDagrun',
      );
    });
  });
});

describe("setup and teardown in a task group", () => {
  function buildGroupDag(): Dag {
    const dag = new Dag("ts_group_job", { queue: "typescript" });
    const job = dag.taskGroup("job");
    const cluster = job.setup("create_cluster", async (): Promise<string> => "cluster-1")();
    const query = job.task(
      "run_query",
      async ({ clusterId }: { clusterId: string }) => clusterId,
    )({
      clusterId: cluster,
    });
    job
      .teardown(async function delete_cluster(_: { clusterId: string }) {}, {
        onFailureFailDagrun: true,
      })({ clusterId: cluster })
      .after(query);
    return dag;
  }

  it("prefixes the ids and registers them as the group's children", () => {
    const serialized = serialize(buildGroupDag());
    const tasks = serializedTasks(serialized);

    expect([...tasks.keys()].sort()).toEqual([
      "job.create_cluster",
      "job.delete_cluster",
      "job.run_query",
    ]);
    const root = serialized["task_group"] as Json;
    const [, group] = (root["children"] as Record<string, [string, Json]>)["job"]!;
    expect(Object.keys(group["children"] as Json).sort()).toEqual([
      "job.create_cluster",
      "job.delete_cluster",
      "job.run_query",
    ]);
  });

  it("serializes the roles of the group's tasks", () => {
    const tasks = serializedTasks(serialize(buildGroupDag()));

    expect(tasks.get("job.create_cluster")).toMatchObject({ is_setup: true });
    expect(tasks.get("job.delete_cluster")).toMatchObject({
      is_teardown: true,
      on_failure_fail_dagrun: true,
      trigger_rule: "all_done_setup_success",
    });
    expect(tasks.get("job.run_query")).not.toHaveProperty("is_setup");
  });

  it("applies the same rules as the Dag's methods", () => {
    const job = new Dag("ts_group_rules").taskGroup("job");

    expect(() => job.setup("s", async () => {}, { onFailureFailDagrun: true })).toThrow(
      'Task "job.s" of Dag "ts_group_rules" sets onFailureFailDagrun',
    );
    expect(() => job.teardown("t", async () => {}, { triggerRule: "all_done" })).toThrow(
      'Teardown "job.t" of Dag "ts_group_rules" sets triggerRule',
    );
    expect(() => job.setup("m", async ({ n }: { n: number }) => n).expand({ n: [1] })).toThrow(
      'Task "job.m" of Dag "ts_group_rules" is a setup task, which cannot be mapped',
    );
  });

  it("nests in a group inside a group", () => {
    const dag = new Dag("ts_nested_roles");
    dag
      .taskGroup("outer")
      .taskGroup("inner")
      .setup("prepare", async () => {})();

    expect(serializedTasks(serialize(dag)).get("outer.inner.prepare")).toMatchObject({
      is_setup: true,
    });
  });
});
