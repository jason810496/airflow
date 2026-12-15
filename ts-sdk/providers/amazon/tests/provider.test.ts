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

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import { Dag } from "@apache-airflow/ts-sdk";
import { describe, expect, it } from "vitest";

import { serializeDag } from "../../../src/coordinator/serde.js";
import { finalizeDag } from "../../../src/sdk/dag.js";
import { getProviderOperator } from "../../../src/sdk/operator-task.js";
import { loadProviderRegistry } from "../../../src/provider/registry.js";
import { generateProviderSpec } from "../../../src/cli/provider-spec/run.js";
import { S3Hook } from "../src/hooks/s3.js";
import "../src/index.js";
import {
  S3CreateObjectOperator,
  S3ListOperator,
  S3ReadObjectOperator,
} from "../src/operators/s3.js";
import { S3KeySensor } from "../src/sensors/s3.js";

const PACKAGE = fileURLToPath(new URL("..", import.meta.url));
const read = (file: string) => readFileSync(new URL(file, `file://${PACKAGE}/`), "utf-8");

interface Spec {
  operators: Record<string, unknown>;
}

describe("the provider's registration", () => {
  it("registers ts.amazon with the Python wrapper's distribution name", async () => {
    const registry = await loadProviderRegistry([]);

    const provider = registry.list().find(({ provider }) => provider === "ts.amazon");
    expect(provider?.pythonPackage).toBe("apache-airflow-providers-ts-amazon");
  });

  it("registers every operator of the spec, and only those, under the spec's class path", async () => {
    const spec = JSON.parse(read("operator-spec.json")) as Spec;
    const registry = await loadProviderRegistry([]);
    const provider = registry.list().find(({ provider }) => provider === "ts.amazon");

    expect(Object.keys(provider?.operators ?? {}).sort()).toEqual(
      Object.keys(spec.operators).sort(),
    );
    for (const classpath of Object.keys(spec.operators)) {
      const operator = getProviderOperator(await registry.operator(classpath));
      expect(`${operator?.module}.${operator?.className}`).toBe(classpath);
      expect(operator?.lifecycle).toBeDefined();
    }
  });

  it("registers the S3 hook for the aws connection type", async () => {
    const registry = await loadProviderRegistry([]);

    expect(await registry.hook("aws")).toBe(S3Hook);
  });

  it("has the fields the provider runner and a bundler read from package.json", () => {
    const manifest = JSON.parse(read("package.json")) as Record<string, unknown>;

    expect(manifest["airflow"]).toEqual({ provider: "ts.amazon" });
    expect(manifest["exports"]).toMatchObject({ ".": { default: "./dist/index.js" } });
    expect(manifest["sideEffects"]).toBeUndefined();
    expect(manifest["files"]).toContain("operator-spec.json");
  });
});

describe("operator-spec.json", () => {
  it("is what airflow-ts-provider-spec writes for the sources", async () => {
    const { text } = await generateProviderSpec({ projectDir: PACKAGE });

    expect(read("operator-spec.json")).toBe(text);
  }, 60_000);
});

describe("the provider's operators in a Dag definition", () => {
  function serialize(dag: Dag): Map<string, Record<string, unknown>> {
    finalizeDag(dag);
    const serialized = serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Record<
      string,
      unknown
    >;
    const tasks = serialized["tasks"] as { __var: Record<string, unknown> }[];
    return new Map(tasks.map(({ __var }) => [__var["task_id"] as string, __var]));
  }

  const dag = new Dag("amazon_demo", { queue: "typescript" });
  dag.task("list", S3ListOperator({ bucket: "reports", prefix: "runs/", awsConnId: "aws_moto" }))();
  dag.task("write", S3CreateObjectOperator({ s3Key: "k", data: "x", replace: true }))();
  dag.task("read", S3ReadObjectOperator({ s3Key: "s3://reports/k" }))();
  dag.task("wait", S3KeySensor({ bucketKey: ["a", "b"], bucketName: "reports" }), {
    pokeInterval: 5,
  })();
  const tasks = serialize(dag);

  it("keeps the Dag's queue, since TypeScript runs these tasks", () => {
    for (const task of tasks.values()) expect(task["queue"]).toBe("typescript");
  });

  it("serializes under the Python class path of the provider", () => {
    expect(tasks.get("list")).toMatchObject({
      task_type: "S3ListOperator",
      _task_module: "airflow.providers.ts.amazon.operators.s3",
      template_fields: ["aws_conn_id", "bucket", "delimiter", "prefix"],
      ui_color: "#ffd700",
    });
    expect(tasks.get("wait")).toMatchObject({
      task_type: "S3KeySensor",
      _task_module: "airflow.providers.ts.amazon.sensors.s3",
      _is_sensor: true,
    });
  });

  it("writes the arguments by Python name, in the order of the params", () => {
    expect(tasks.get("list")?.["_operator_kwargs"]).toEqual([
      { name: "bucket", kind: "literal", value: "reports" },
      { name: "prefix", kind: "literal", value: "runs/" },
      { name: "aws_conn_id", kind: "literal", value: "aws_moto" },
    ]);
    expect(tasks.get("write")?.["_operator_kwargs"]).toEqual([
      { name: "s3_key", kind: "literal", value: "k" },
      { name: "data", kind: "literal", value: "x" },
      { name: "replace", kind: "literal", value: true },
    ]);
  });

  it("writes the sensor settings: reschedule from the sensor, the poke interval from the options", () => {
    expect(tasks.get("wait")).toMatchObject({ reschedule: true, poke_interval: 5 });
  });
});

describe("the provider's sensor options", () => {
  it("lets the task options choose poke mode over the sensor's reschedule default", () => {
    const dag = new Dag("poke_mode");
    dag.task("wait", S3KeySensor({ bucketKey: "k", bucketName: "b" }), { mode: "poke" })();
    finalizeDag(dag);
    const serialized = serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as {
      tasks: { __var: Record<string, unknown> }[];
    };

    expect(serialized.tasks[0]?.__var).toMatchObject({ _is_sensor: true, reschedule: false });
  });
});
