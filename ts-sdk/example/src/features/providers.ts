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

// Provider operators in a Dag definition. `ts_providers` uses the generated bindings of the Python
// `amazon` and `common.ai` providers, so a Python worker builds and runs these tasks: a bucket, an
// object written from an upstream TypeScript task, a listing, a key sensor, an LLM call on the
// offline `test` model, and a Redshift Data statement that does not wait for completion. Two sensors
// of the `standard` provider read a `Date` and a number of seconds through hand-written bindings,
// because no generated package covers `standard`.
//
// The `ts_*` tasks use the TypeScript Amazon provider instead. Its operators, sensor and hook run in
// the Node runtime and reach S3 through OpenDAL, which the bundle leaves out, so the worker resolves
// it from `node_modules`.
//
// Setup:
//
// - `aws_default` points at an S3 and Redshift Data endpoint such as moto.
// - `pydanticai_default` exists. The `test` model answers offline, so the connection only has to be
//   there.
// - `opendal` is installed above the bundle, which `pnpm install` in this directory does.

import { Bundle, Dag, defineProviderOperator, getContext } from "@apache-airflow/ts-sdk";
import { RedshiftDataOperator } from "@apache-airflow/providers-python-amazon/aws/operators/redshift_data";
import {
  S3CreateBucketOperator,
  S3CreateObjectOperator,
  S3ListOperator,
} from "@apache-airflow/providers-python-amazon/aws/operators/s3";
import { S3KeySensor } from "@apache-airflow/providers-python-amazon/aws/sensors/s3";
import { LLMOperator } from "@apache-airflow/providers-python-common-ai/operators/llm";
import { S3Hook } from "@apache-airflow/providers-amazon/hooks/s3";
import {
  S3CreateObjectOperator as TsS3CreateObject,
  S3ListOperator as TsS3List,
  S3ReadObjectOperator as TsS3Read,
} from "@apache-airflow/providers-amazon/operators/s3";
import { S3KeySensor as TsS3KeySensor } from "@apache-airflow/providers-amazon/sensors/s3";

const BUCKET = "ts-providers-demo";
const CONN = "aws_default";

const DateTimeSensor = defineProviderOperator<{
  targetTime: Date;
  pokeInterval?: number;
  mode?: string;
}>({
  module: "airflow.providers.standard.sensors.date_time",
  className: "DateTimeSensor",
  params: {
    targetTime: { name: "target_time", required: true, format: "date-time" },
    pokeInterval: { name: "poke_interval" },
    mode: { name: "mode" },
  },
  templateFields: ["target_time"],
  isSensor: true,
});

const TimeDeltaSensor = defineProviderOperator<{
  delta: number;
  pokeInterval?: number;
  mode?: string;
}>({
  module: "airflow.providers.standard.sensors.time_delta",
  className: "TimeDeltaSensor",
  params: {
    delta: { name: "delta", required: true, format: "duration-seconds" },
    pokeInterval: { name: "poke_interval" },
    mode: { name: "mode" },
  },
  templateFields: ["delta"],
  isSensor: true,
});

export const dag = new Dag("ts_providers", {
  catchup: false,
  tags: ["typescript", "providers"],
  queue: "typescript",
});

const bucket = dag.task(
  "make_bucket",
  S3CreateBucketOperator({ bucketName: BUCKET, awsConnId: CONN }),
)();

const report = dag.task("build_report", async () => JSON.stringify({ total: 120 }))();

const written = dag.task(
  "write_report",
  S3CreateObjectOperator({
    s3Bucket: BUCKET,
    s3Key: "runs/{{ run_id }}.json",
    data: report,
    replace: true,
    awsConnId: CONN,
  }),
)();
bucket.before(written);

const listed = dag.task(
  "list_reports",
  S3ListOperator({ bucket: BUCKET, prefix: "runs/{{ run_id }}", awsConnId: CONN }),
)();
written.before(listed);

const waited = dag.task(
  "wait_report_key",
  S3KeySensor({
    bucketKey: "runs/{{ run_id }}.json",
    bucketName: BUCKET,
    awsConnId: CONN,
    pokeInterval: 2,
  }),
)();
written.before(waited);

const asked = dag.task(
  "ask_llm",
  LLMOperator({
    prompt: "Say ok about {{ ti.xcom_pull(task_ids='list_reports') }}",
    llmConnId: "pydanticai_default",
    modelId: "test",
  }),
)();
listed.before(asked);

dag.task(
  "redshift_resumable",
  RedshiftDataOperator({
    sql: "select 1",
    database: "dev",
    clusterIdentifier: "demo",
    dbUser: "demo",
    waitForCompletion: false,
    awsConnId: CONN,
  }),
  { retries: 1 },
)();

dag.task(
  "wait_date",
  DateTimeSensor({ targetTime: new Date("2020-01-01T00:00:00Z"), pokeInterval: 2 }),
)();

dag.task("wait_delta", TimeDeltaSensor({ delta: 3, pokeInterval: 2, mode: "reschedule" }))();

const tsWritten = dag.task(
  "ts_write",
  TsS3CreateObject({
    s3Bucket: BUCKET,
    s3Key: "ts/{{ run_id }}.txt",
    data: "hello from ts",
    replace: true,
    awsConnId: CONN,
  }),
)();
bucket.before(tsWritten);

const tsWaited = dag.task(
  "ts_wait",
  TsS3KeySensor({ bucketKey: "ts/{{ run_id }}.txt", bucketName: BUCKET, awsConnId: CONN }),
  { pokeInterval: 2 },
)();
tsWritten.before(tsWaited);

const tsRead = dag.task(
  "ts_read",
  TsS3Read({ s3Bucket: BUCKET, s3Key: "ts/{{ run_id }}.txt", awsConnId: CONN }),
)();
tsWaited.before(tsRead);

const tsListed = dag.task(
  "ts_list",
  TsS3List({ bucket: BUCKET, prefix: "ts/{{ run_id }}", awsConnId: CONN }),
)();
tsRead.before(tsListed);

const tsHook = dag.task("ts_hook", async () => {
  const keys = await new S3Hook(CONN).listKeys(BUCKET, `ts/${getContext().ti.runId}`);
  return keys.length;
})();
tsListed.before(tsHook);

// The key shows up about 7 seconds after the sensor starts, so the sensor reschedules a few times.
const pause = dag.task("ts_pause", async () => {
  await new Promise((resolve) => setTimeout(resolve, 7000));
})();
const tsLate = dag.task(
  "ts_write_late",
  TsS3CreateObject({
    s3Bucket: BUCKET,
    s3Key: "late/{{ run_id }}.txt",
    data: "late",
    replace: true,
    awsConnId: CONN,
  }),
)();
bucket.before(pause);
pause.before(tsLate);
const tsWaitLate = dag.task(
  "ts_wait_late",
  TsS3KeySensor({
    bucketKey: "late/{{ run_id }}*",
    bucketName: BUCKET,
    wildcardMatch: true,
    awsConnId: CONN,
  }),
  { pokeInterval: 2 },
)();
bucket.before(tsWaitLate);

const bundle = new Bundle(dag);
await bundle.serve();
