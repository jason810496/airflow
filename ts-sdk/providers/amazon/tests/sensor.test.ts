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

import { BaseSensor } from "@apache-airflow/ts-sdk";
import { Operator } from "opendal";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type { CoordinatorClient } from "../../../src/coordinator/client.js";
import { createExecutionTimeout } from "../../../src/coordinator/execution-timeout.js";
import { runLifecycle, type LifecycleHost } from "../../../src/coordinator/lifecycle.js";
import type { LogChannel } from "../../../src/coordinator/log-channel.js";
import type { StartupDetails } from "../../../src/coordinator/protocol.js";
import { getProviderOperator } from "../../../src/sdk/operator-task.js";
import type { TaskContext } from "../../../src/sdk/task.js";
import { S3KeySensor, type S3KeySensorArgs } from "../src/sensors/s3.js";
import { CONNECTION, inTask } from "./scope.js";
import { resetBuckets, stores } from "./memory-opendal.js";

// The sensor opens its `s3` buckets through `opendal`; here each bucket is an in-memory store.
vi.mock("opendal", async (importOriginal) =>
  (await import("./memory-opendal.js")).memoryOpendal(await importOriginal()),
);

beforeEach(resetBuckets);

const put = async (name: string, key: string) => {
  const store = stores.get(name) ?? new Operator("s3", { bucket: name });
  await store.write(key, Buffer.from("", "utf-8"));
};

function newSensor(): BaseSensor<S3KeySensorArgs, never> {
  const instance = getProviderOperator(S3KeySensor)?.lifecycle?.create();
  if (!(instance instanceof BaseSensor)) throw new Error("S3KeySensor is not a sensor");
  return instance as BaseSensor<S3KeySensorArgs, never>;
}

const poke = (args: S3KeySensorArgs) =>
  inTask(async () => newSensor().poke(args), { aws_default: CONNECTION });

describe("S3KeySensor", () => {
  it("is done when the key exists, and not before", async () => {
    const args = { bucketKey: "runs/a.json", bucketName: "reports" };

    expect(await poke(args)).toBe(false);
    await put("reports", "runs/a.json");
    expect(await poke(args)).toBe(true);
  });

  it("waits for every key of a list", async () => {
    await put("lists", "a");
    const args = { bucketKey: ["a", "b"], bucketName: "lists" };

    expect(await poke(args)).toBe(false);
    await put("lists", "b");
    expect(await poke(args)).toBe(true);
  });

  it("takes the bucket from an s3 URL", async () => {
    await put("urls", "dir/a.txt");

    expect(await poke({ bucketKey: "s3://urls/dir/a.txt" })).toBe(true);
    expect(await poke({ bucketKey: "s3://urls/dir/b.txt" })).toBe(false);
  });

  it("reads the key as a pattern with wildcardMatch", async () => {
    await put("patterns", "runs/2026-12-15/part-1.csv");
    const args = { bucketName: "patterns", wildcardMatch: true };

    expect(await poke({ ...args, bucketKey: "runs/*/part-?.csv" })).toBe(true);
    expect(await poke({ ...args, bucketKey: "runs/*/part-?.json" })).toBe(false);
    expect(await poke({ bucketName: "patterns", bucketKey: "runs/*/part-?.csv" })).toBe(false);
  });

  it("reads the connection once, however often it pokes", async () => {
    await put("reads", "a");
    const sensor = newSensor();
    const reads: string[] = [];

    await inTask(
      async () => {
        await sensor.poke({ bucketKey: "a", bucketName: "reads" });
        await sensor.poke({ bucketKey: "b", bucketName: "reads" });
      },
      { aws_default: CONNECTION },
      reads,
    );

    expect(reads).toEqual(["aws_default"]);
  });

  it("refuses an s3 URL next to a bucket name", async () => {
    await expect(poke({ bucketKey: "s3://urls/a", bucketName: "urls" })).rejects.toThrow(TypeError);
  });

  it("waits in reschedule mode, so it holds no worker slot between pokes", () => {
    expect(newSensor().settings()).toEqual({ mode: "reschedule" });
  });
});

describe("S3KeySensor through the lifecycle runner", () => {
  function host(args: S3KeySensorArgs): LifecycleHost {
    const stop = new AbortController();
    const timeout = createExecutionTimeout({}, stop.signal, async () => true);
    const ctx = { ti: { dagId: "d", taskId: "wait" }, signal: timeout.signal } as TaskContext;
    const getConnectionOrThrow = vi.fn(async () => CONNECTION);
    const client = {
      setXCom: vi.fn(async () => undefined),
      getConnectionOrThrow,
      resolveArgBindings: vi.fn(),
    } as unknown as CoordinatorClient;
    const logs = { info: vi.fn(), warning: vi.fn(), error: vi.fn() } as unknown as LogChannel;
    const bindings = Object.entries(args).map(([name, value]) => ({
      name,
      kind: "literal",
      value,
    }));
    return {
      details: {
        ti: { id: "ti-1", task_id: "wait" },
        ti_context: { arg_bindings: bindings },
      } as unknown as StartupDetails,
      scope: {
        ctx,
        client,
        sensor: {
          rescheduleCount: 0,
          firstRescheduleStart: null,
          fetchFirstRescheduleStart: vi.fn(),
        },
        logs,
      },
      client,
      logs,
      timeout,
      doXcomPush: true,
    };
  }

  it("reschedules the task while the key is missing, and succeeds once it exists", async () => {
    const args = { bucketKey: "runs/ready.json", bucketName: "lifecycle" };

    expect(await runLifecycle(host(args), newSensor())).toMatchObject({ type: "RescheduleTask" });
    await put("lifecycle", "runs/ready.json");
    expect(await runLifecycle(host(args), newSensor())).toMatchObject({ type: "SucceedTask" });
  });
});
