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

import { BaseSensor, defineProviderOperator, type SensorSettings } from "@apache-airflow/ts-sdk";

import { S3Hook } from "../hooks/s3.js";

export interface S3KeySensorArgs {
  /** One key, or several that must all exist. A key is relative to the bucket or an `s3://` URL. */
  readonly bucketKey: string | readonly string[];
  /** Omit it when `bucketKey` is an `s3://` URL. */
  readonly bucketName?: string | null;
  /** Read `bucketKey` as a pattern: `*`, `?` and `[seq]` are wildcards.
   * @default false */
  readonly wildcardMatch?: boolean;
  /** @default "aws_default" */
  readonly awsConnId?: string;
}

class S3Key extends BaseSensor<S3KeySensorArgs, never> {
  #hook: S3Hook | undefined;

  /** The sensor waits in `reschedule` mode, so it holds no worker slot between pokes. */
  override settings(): SensorSettings {
    return { mode: "reschedule" };
  }

  async poke({
    bucketKey,
    bucketName,
    wildcardMatch,
    awsConnId,
  }: S3KeySensorArgs): Promise<boolean> {
    const hook = (this.#hook ??= new S3Hook(awsConnId));
    for (const entry of typeof bucketKey === "string" ? [bucketKey] : bucketKey) {
      const [bucket, key] = S3Hook.getS3BucketKey(bucketName, entry, "bucketName", "bucketKey");
      const found = wildcardMatch
        ? await hook.checkForWildcardKey(key, bucket)
        : await hook.checkForKey(key, bucket);
      if (!found) return false;
    }
    return true;
  }
}

/** Waits for a key, or a key pattern, as `S3KeySensor` of the Python provider does. */
export const S3KeySensor = defineProviderOperator<S3KeySensorArgs, undefined>(
  {
    module: "airflow.providers.ts.amazon.sensors.s3",
    className: "S3KeySensor",
    params: {
      bucketKey: { name: "bucket_key", required: true },
      bucketName: { name: "bucket_name" },
      wildcardMatch: { name: "wildcard_match" },
      awsConnId: { name: "aws_conn_id" },
    },
    templateFields: ["aws_conn_id", "bucket_key", "bucket_name"],
    isSensor: true,
    uiColor: "#e6f1f2",
  },
  S3Key,
);
