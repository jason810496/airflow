<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# @apache-airflow/providers-amazon

The Amazon provider for [`@apache-airflow/ts-sdk`](../../README.md), written in TypeScript. Its S3
hook, operators and sensor run in the Node runtime and talk to S3 through
[Apache OpenDAL](https://opendal.apache.org/), so a task needs no Python worker. The operators keep
the names and arguments of the Python `apache-airflow-providers-amazon` ones. To run the Python
operators from a TypeScript Dag instead, use
[`@apache-airflow/providers-python-amazon`](../python/amazon/README.md).

## Installation

```bash
npm install @apache-airflow/providers-amazon
```

`opendal` is a native module, so `airflow-ts-pack` leaves it out of a bundle and the worker resolves
it from `node_modules` at run time. Install it next to the bundle on every worker with
`npm install opendal@0.49.13 --prefix <bundle dir>`. The Dag processor does not load it.

## Use in a Dag

```ts
import { Dag } from "@apache-airflow/ts-sdk";
import {
  S3CreateObjectOperator,
  S3ListOperator,
} from "@apache-airflow/providers-amazon/operators/s3";
import { S3KeySensor } from "@apache-airflow/providers-amazon/sensors/s3";

const dag = new Dag("s3_report", { schedule: "@daily" });

const written = dag.task(
  "write",
  S3CreateObjectOperator({ s3Bucket: "reports", s3Key: "daily/{{ ds }}.json", data: "{}" }),
)();
const ready = dag.task(
  "ready",
  S3KeySensor({ bucketKey: "daily/{{ ds }}.json", bucketName: "reports" }),
)();
written.before(ready);
dag.task("list", S3ListOperator({ bucket: "reports", prefix: "daily/" }))();
```

A task can also use the hook, as a Python task uses `S3Hook`:

```ts
import { S3Hook } from "@apache-airflow/providers-amazon/hooks/s3";

dag.task(
  "count",
  async () => (await new S3Hook("aws_default").listKeys("reports", "daily/")).length,
)();
```

## Operators

| Name                     | Module                                          | Returns             |
| ------------------------ | ----------------------------------------------- | ------------------- |
| `S3ListOperator`         | `@apache-airflow/providers-amazon/operators/s3` | the keys, as a list |
| `S3CreateObjectOperator` | `@apache-airflow/providers-amazon/operators/s3` | nothing             |
| `S3ReadObjectOperator`   | `@apache-airflow/providers-amazon/operators/s3` | the text of the key |
| `S3KeySensor`            | `@apache-airflow/providers-amazon/sensors/s3`   | nothing             |

The arguments are the Python ones in camel case. Every template field takes a Jinja template, or the
result of another task. `S3KeySensor` waits in `reschedule` mode. Set `mode: "poke"` in its task
options to hold a worker slot instead. It reads `*`, `?` and `[seq]` as wildcards when
`wildcardMatch` is true.

## S3 connections

`S3Hook` reads the Airflow connection of type `aws` and maps it to OpenDAL options:

| Connection                                         | OpenDAL option                                |
| -------------------------------------------------- | --------------------------------------------- |
| login and password                                 | `access_key_id`, `secret_access_key`          |
| extra `aws_access_key_id`, `aws_secret_access_key` | the same, when login or password is empty     |
| extra `aws_session_token`                          | `session_token`                               |
| extra `region_name`                                | `region` (`us-east-1` with a custom endpoint) |
| extra `endpoint_url`                               | `endpoint`                                    |

A connection with no credentials uses the ones OpenDAL finds in the environment. A field that would
change the credentials or the signing, and that the hook cannot apply yet, fails the task instead of
being ignored: `role_arn`, `assume_role_method`, `assume_role_kwargs`, `profile_name`,
`session_kwargs`, `config_kwargs`, `service_config`, and `verify` other than `true`.

## Python Dags and other SDKs

The package carries `operator-spec.json`, which lists each operator under its Python class path with
its arguments. A Python Dag and the other SDKs get their wrappers from it. The Python package
`apache-airflow-providers-ts-amazon` holds the wrappers for a Python Dag. For a task that a Python
Dag declares, the coordinator starts `airflow-ts-provider-runner`, which finds the operator by its
class path. Install this package and the SDK into the directory that the coordinator's
`node_modules_path` names.

To regenerate the spec after a change, run `pnpm run generate:spec` in `ts-sdk`. `pnpm run check:spec`
fails when the committed file is out of date, and a unit test fails on the same drift.
