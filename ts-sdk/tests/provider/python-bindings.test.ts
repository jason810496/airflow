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

// The generated bindings of the Python `amazon` and `common.ai` providers, as a Dag author uses
// them. `pnpm typecheck` checks the `@ts-expect-error` lines, which pin the argument types.

import { DmsModifyTaskOperator } from "@apache-airflow/providers-python-amazon/aws/operators/dms";
import { RedshiftDataOperator } from "@apache-airflow/providers-python-amazon/aws/operators/redshift_data";
import {
  S3CreateObjectOperator,
  S3ListOperator,
} from "@apache-airflow/providers-python-amazon/aws/operators/s3";
import { S3KeySensor } from "@apache-airflow/providers-python-amazon/aws/sensors/s3";
import { LLMOperator } from "@apache-airflow/providers-python-common-ai/operators/llm";
import { describe, expect, it } from "vitest";

import { serializeDag } from "../../src/coordinator/serde.js";
import { Dag, finalizeDag } from "../../src/sdk/dag.js";

type Json = Record<string, unknown>;

function serialize(dag: Dag): Map<string, Json> {
  finalizeDag(dag);
  const serialized = serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Json;
  const tasks = serialized["tasks"] as { __var: Json }[];
  return new Map(tasks.map(({ __var }) => [__var["task_id"] as string, __var]));
}

describe("a binding of a Python provider", () => {
  it("serializes under the Python class path as a stub that holds the Python names", () => {
    const dag = new Dag("d");
    dag.task(
      "list_reports",
      S3ListOperator({ bucket: "reports", prefix: "runs/", awsConnId: "aws_default" }),
    )();

    const task = serialize(dag).get("list_reports")!;

    expect(task).toMatchObject({
      task_type: "S3ListOperator",
      _task_module: "airflow.providers.amazon.aws.operators.s3",
      template_fields: ["aws_conn_id", "bucket", "delimiter", "prefix", "region_name", "verify"],
      ui_color: "#ffd700",
      is_stub: true,
    });
    expect(task["_operator_kwargs"]).toEqual([
      { name: "bucket", kind: "literal", value: "reports" },
      { name: "prefix", kind: "literal", value: "runs/" },
      { name: "aws_conn_id", kind: "literal", value: "aws_default" },
    ]);
    expect(task).not.toHaveProperty("_is_sensor");
  });

  it("takes a task result for a template field, which draws an edge", () => {
    const dag = new Dag("d");
    const report = dag.task("build_report", async () => JSON.stringify({ total: 120 }))();
    dag.task(
      "write_report",
      S3CreateObjectOperator({
        s3Bucket: "reports",
        s3Key: "runs/{{ run_id }}.json",
        data: report,
      }),
    )();

    const tasks = serialize(dag);
    const task = tasks.get("write_report")!;

    expect(task["_operator_kwargs"]).toEqual([
      { name: "s3_bucket", kind: "literal", value: "reports" },
      { name: "s3_key", kind: "literal", value: "runs/{{ run_id }}.json" },
      { name: "data", kind: "xcom", task_id: "build_report" },
    ]);
    expect(tasks.get("build_report")!["downstream_task_ids"]).toEqual(["write_report"]);
  });

  it("writes a Date and a number of seconds with their value_schema", () => {
    const dag = new Dag("d");
    dag.task(
      "modify",
      DmsModifyTaskOperator({
        replicationTaskArn: "arn:aws:dms:task",
        cdcStartTime: new Date("2026-12-01T08:30:00Z"),
      }),
    )();
    dag.task(
      "ask",
      LLMOperator({ prompt: "ok?", llmConnId: "llm_test", modelId: "test", approvalTimeout: 90 }),
    )();

    const tasks = serialize(dag);

    expect(tasks.get("modify")!["_operator_kwargs"]).toEqual([
      { name: "replication_task_arn", kind: "literal", value: "arn:aws:dms:task" },
      {
        name: "cdc_start_time",
        kind: "literal",
        value: "2026-12-01T08:30:00.000Z",
        value_schema: { type: "string", format: "date-time" },
      },
    ]);
    expect(tasks.get("ask")!["_operator_kwargs"]).toEqual([
      { name: "prompt", kind: "literal", value: "ok?" },
      { name: "llm_conn_id", kind: "literal", value: "llm_test" },
      { name: "model_id", kind: "literal", value: "test" },
      {
        name: "approval_timeout",
        kind: "literal",
        value: 90,
        value_schema: { type: "number", format: "duration-seconds" },
      },
    ]);
  });

  it("marks a sensor, and keeps its Python settings as arguments", () => {
    const dag = new Dag("d");
    dag.task(
      "wait_for_key",
      S3KeySensor({
        bucketKey: "runs/a.json",
        bucketName: "reports",
        pokeInterval: 5,
        mode: "reschedule",
      }),
    )();

    const task = serialize(dag).get("wait_for_key")!;

    expect(task).toMatchObject({
      task_type: "S3KeySensor",
      _task_module: "airflow.providers.amazon.aws.sensors.s3",
      _is_sensor: true,
      is_stub: true,
    });
    expect(task["_operator_kwargs"]).toEqual([
      { name: "bucket_key", kind: "literal", value: "runs/a.json" },
      { name: "bucket_name", kind: "literal", value: "reports" },
      { name: "poke_interval", kind: "literal", value: 5 },
      { name: "mode", kind: "literal", value: "reschedule" },
    ]);
  });

  it("takes a list or a string where the Python argument is either", () => {
    const dag = new Dag("d");
    dag.task(
      "statements",
      RedshiftDataOperator({
        sql: ["select 1", "select 2"],
        database: "dev",
        clusterIdentifier: "demo",
        waitForCompletion: false,
      }),
      { retries: 1 },
    )();

    const task = serialize(dag).get("statements")!;

    expect(task["_operator_kwargs"]).toContainEqual({
      name: "sql",
      kind: "literal",
      value: ["select 1", "select 2"],
    });
    expect(task["_operator_kwargs"]).toContainEqual({
      name: "wait_for_completion",
      kind: "literal",
      value: false,
    });
    expect(task["retries"]).toBe(1);
  });

  it("does not take the Dag's queue", () => {
    const dag = new Dag("d", { queue: "typescript" });
    dag.task("list", S3ListOperator({ bucket: "reports" }))();
    dag.task("list_here", S3ListOperator({ bucket: "reports" }), { queue: "python" })();

    const tasks = serialize(dag);

    expect(tasks.get("list")).not.toHaveProperty("queue");
    expect(tasks.get("list_here")!["queue"]).toBe("python");
  });

  it("checks the arguments against the Python signature", () => {
    // @ts-expect-error the required argument `bucket` is missing
    expect(() => S3ListOperator({ prefix: "runs/" })).toThrow(/needs the argument "bucket"/);
    // @ts-expect-error `bucket` is a string
    S3ListOperator({ bucket: 1 });
    // @ts-expect-error `prefix` is not an argument of the Python operator under that name
    expect(() => S3ListOperator({ bucket: "b", pref: "x" })).toThrow(/Unknown argument "pref"/);
    // @ts-expect-error `cdcStartTime` is a Date, not a string
    DmsModifyTaskOperator({ replicationTaskArn: "arn", cdcStartTime: "2026-12-01" });
    // @ts-expect-error `approvalTimeout` is a number of seconds
    LLMOperator({ prompt: "p", llmConnId: "c", approvalTimeout: "90" });
  });
});
