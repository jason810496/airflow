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

import { BaseOperator, defineProviderOperator } from "@apache-airflow/ts-sdk";

import { S3Hook } from "../hooks/s3.js";

export interface S3ListOperatorArgs {
  readonly bucket: string;
  /** @default "" */
  readonly prefix?: string;
  /** @default "" */
  readonly delimiter?: string;
  /** @default "aws_default" */
  readonly awsConnId?: string;
}

class S3List extends BaseOperator<S3ListOperatorArgs, string[]> {
  execute({ bucket, prefix, delimiter, awsConnId }: S3ListOperatorArgs): Promise<string[]> {
    return new S3Hook(awsConnId).listKeys(bucket, prefix, delimiter);
  }
}

/** Lists the keys of a bucket that start with `prefix`, as `S3ListOperator` of the Python provider does. */
export const S3ListOperator = defineProviderOperator<S3ListOperatorArgs, string[]>(
  {
    module: "airflow.providers.ts.amazon.operators.s3",
    className: "S3ListOperator",
    params: {
      bucket: { name: "bucket", required: true },
      prefix: { name: "prefix" },
      delimiter: { name: "delimiter" },
      awsConnId: { name: "aws_conn_id" },
    },
    templateFields: ["aws_conn_id", "bucket", "delimiter", "prefix"],
    uiColor: "#ffd700",
  },
  S3List,
);

export interface S3CreateObjectOperatorArgs {
  readonly s3Bucket?: string | null;
  readonly s3Key: string;
  readonly data: string;
  /** Overwrite an existing key. The task fails on one when it is `false`.
   * @default false */
  readonly replace?: boolean;
  /** @default "aws_default" */
  readonly awsConnId?: string;
}

class S3CreateObject extends BaseOperator<S3CreateObjectOperatorArgs, void> {
  async execute({
    s3Bucket,
    s3Key,
    data,
    replace,
    awsConnId,
  }: S3CreateObjectOperatorArgs): Promise<void> {
    const [bucket, key] = S3Hook.getS3BucketKey(s3Bucket, s3Key, "s3Bucket", "s3Key");
    await new S3Hook(awsConnId).loadString(data, key, bucket, replace);
  }
}

/** Writes text to a key, as `S3CreateObjectOperator` of the Python provider does. */
export const S3CreateObjectOperator = defineProviderOperator<S3CreateObjectOperatorArgs, void>(
  {
    module: "airflow.providers.ts.amazon.operators.s3",
    className: "S3CreateObjectOperator",
    params: {
      s3Bucket: { name: "s3_bucket" },
      s3Key: { name: "s3_key", required: true },
      data: { name: "data", required: true },
      replace: { name: "replace" },
      awsConnId: { name: "aws_conn_id" },
    },
    templateFields: ["aws_conn_id", "data", "s3_bucket", "s3_key"],
  },
  S3CreateObject,
);

export interface S3ReadObjectOperatorArgs {
  readonly s3Bucket?: string | null;
  readonly s3Key: string;
  /** @default "aws_default" */
  readonly awsConnId?: string;
}

class S3ReadObject extends BaseOperator<S3ReadObjectOperatorArgs, string> {
  execute({ s3Bucket, s3Key, awsConnId }: S3ReadObjectOperatorArgs): Promise<string> {
    const [bucket, key] = S3Hook.getS3BucketKey(s3Bucket, s3Key, "s3Bucket", "s3Key");
    return new S3Hook(awsConnId).readKey(key, bucket);
  }
}

/** Returns the text of a key, as `S3ReadObjectOperator` of the Python provider does. */
export const S3ReadObjectOperator = defineProviderOperator<S3ReadObjectOperatorArgs, string>(
  {
    module: "airflow.providers.ts.amazon.operators.s3",
    className: "S3ReadObjectOperator",
    params: {
      s3Bucket: { name: "s3_bucket" },
      s3Key: { name: "s3_key", required: true },
      awsConnId: { name: "aws_conn_id" },
    },
    templateFields: ["aws_conn_id", "s3_bucket", "s3_key"],
  },
  S3ReadObject,
);
