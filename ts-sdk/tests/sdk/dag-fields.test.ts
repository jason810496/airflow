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

import type { DagRunType as SupervisorDagRunType } from "../../src/generated/supervisor.js";
import { checkDagFields, checkExecutorConfig } from "../../src/sdk/dag-fields.js";
import { Dag, type DagSpec, type TaskSpec } from "../../src/sdk/dag.js";

describe("checkDagFields", () => {
  it("accepts every field, and none", () => {
    expect(() =>
      checkDagFields('Dag "d"', {
        ownerLinks: { alice: "https://example.com/alice" },
        accessControl: { viewers: { DAGs: ["can_read"], "DAG Runs": [] } },
        allowedRunTypes: ["scheduled", "manual"],
        rerunWithLatestVersion: false,
      }),
    ).not.toThrow();
    expect(() => checkDagFields('Dag "d"', {})).not.toThrow();
    expect(() =>
      checkDagFields('Dag "d"', { ownerLinks: {}, accessControl: {}, allowedRunTypes: [] }),
    ).not.toThrow();
  });

  it("rejects owner links that are not links by owner name", () => {
    expect(() => checkDagFields('Dag "d"', { ownerLinks: ["a"] })).toThrow(
      'ownerLinks of Dag "d" must be an object of links by owner name',
    );
    expect(() => checkDagFields('Dag "d"', { ownerLinks: { alice: 3 } })).toThrow(
      'ownerLinks of Dag "d" must give owner "alice" a link as a string',
    );
  });

  it("rejects access control that is not permissions by resource and role", () => {
    expect(() => checkDagFields('Dag "d"', { accessControl: [] })).toThrow(
      'accessControl of Dag "d" must be an object of resources by role',
    );
    // Python also takes a bare list of permissions, which this SDK does not.
    expect(() => checkDagFields('Dag "d"', { accessControl: { viewers: ["can_read"] } })).toThrow(
      'must give role "viewers" an object of permissions by resource',
    );
    expect(() =>
      checkDagFields('Dag "d"', { accessControl: { viewers: { DAGs: "can_read" } } }),
    ).toThrow('must give role "viewers" an array of strings for resource "DAGs"');
    expect(() => checkDagFields('Dag "d"', { accessControl: { viewers: { DAGs: [1] } } })).toThrow(
      'an array of strings for resource "DAGs"',
    );
  });

  it("rejects a run type Airflow does not know", () => {
    expect(() => checkDagFields('Dag "d"', { allowedRunTypes: "manual" })).toThrow(
      'allowedRunTypes of Dag "d" must be an array of run types',
    );
    expect(() => checkDagFields('Dag "d"', { allowedRunTypes: ["manual", "weekly"] })).toThrow(
      /has "weekly", which is not a run type; use one of backfill, scheduled, manual/,
    );
    expect(() => checkDagFields('Dag "d"', { allowedRunTypes: [1] })).toThrow(
      /has a value, which is not a run type/,
    );
    // An inherited property name is not a run type.
    expect(() => checkDagFields('Dag "d"', { allowedRunTypes: ["toString"] })).toThrow(
      /which is not a run type/,
    );
  });

  it("names every run type the supervisor schema has", () => {
    const supervisor: Record<SupervisorDagRunType, true> = {
      backfill: true,
      scheduled: true,
      manual: true,
      operator_triggered: true,
      asset_triggered: true,
      asset_materialization: true,
    };

    for (const runType of Object.keys(supervisor)) {
      expect(() => checkDagFields("Dag", { allowedRunTypes: [runType] })).not.toThrow();
    }
  });

  it("rejects a rerunWithLatestVersion that is not a boolean", () => {
    expect(() => checkDagFields('Dag "d"', { rerunWithLatestVersion: "yes" })).toThrow(
      'rerunWithLatestVersion of Dag "d" must be true or false',
    );
    expect(() => checkDagFields('Dag "d"', { rerunWithLatestVersion: null })).toThrow(
      "must be true or false",
    );
  });
});

describe("checkExecutorConfig", () => {
  it("accepts nested JSON and nothing", () => {
    expect(() => checkExecutorConfig("task", undefined)).not.toThrow();
    expect(() => checkExecutorConfig("task", {})).not.toThrow();
    expect(() =>
      checkExecutorConfig("task", { KubernetesExecutor: { image: "w:1", args: ["a", 2, null] } }),
    ).not.toThrow();
  });

  it("rejects what is not an object or that JSON cannot carry", () => {
    expect(() => checkExecutorConfig('task "t"', [])).toThrow(
      'executorConfig of task "t" must be an object',
    );
    expect(() => checkExecutorConfig('task "t"', { at: new Date() })).toThrow(
      /executorConfig of task "t" holds a Date/,
    );
  });
});

describe("the Dag and task options", () => {
  it("are kept on the spec", () => {
    const dag = new Dag("d", {
      ownerLinks: { alice: "https://example.com/alice" },
      accessControl: { viewers: { DAGs: ["can_read"] } },
      allowedRunTypes: ["manual"],
      rerunWithLatestVersion: true,
    });
    dag.task("t", async () => undefined, { executorConfig: { pod: { image: "w:1" } } });

    expect(dag.spec).toEqual({
      ownerLinks: { alice: "https://example.com/alice" },
      accessControl: { viewers: { DAGs: ["can_read"] } },
      allowedRunTypes: ["manual"],
      rerunWithLatestVersion: true,
    });
  });

  it("are rejected at the Dag, naming it", () => {
    expect(() => new Dag("d", { allowedRunTypes: ["weekly"] } as unknown as DagSpec)).toThrow(
      'allowedRunTypes of Dag "d" has "weekly"',
    );
    expect(() => new Dag("d", { ownerLinks: { a: 1 } } as unknown as DagSpec)).toThrow(
      'ownerLinks of Dag "d"',
    );
  });

  it("are rejected at the task, naming it", () => {
    const dag = new Dag("d");

    expect(() =>
      dag.task("t", async () => undefined, { executorConfig: [] } as unknown as TaskSpec),
    ).toThrow('executorConfig of task "t" of Dag "d" must be an object');
  });

  it("cannot be changed through the objects the author passed", () => {
    const allowedRunTypes: ("manual" | "scheduled")[] = ["manual"];
    const accessControl = { viewers: { DAGs: ["can_read"] } };
    const dag = new Dag("d", { allowedRunTypes, accessControl });
    allowedRunTypes.push("scheduled");
    accessControl.viewers.DAGs.push("can_edit");

    expect(dag.spec.allowedRunTypes).toEqual(["manual"]);
    expect(dag.spec.accessControl).toEqual({ viewers: { DAGs: ["can_read"] } });
  });

  it("are type errors when the shape is wrong", () => {
    // @ts-expect-error a run type is one of Airflow's
    const runTypes: DagSpec = { allowedRunTypes: ["weekly"] };
    // @ts-expect-error permissions are an array of strings per resource
    const control: DagSpec = { accessControl: { viewers: ["can_read"] } };
    // @ts-expect-error a link is a string
    const links: DagSpec = { ownerLinks: { alice: 1 } };
    expect([runTypes, control, links]).toHaveLength(3);
  });
});
