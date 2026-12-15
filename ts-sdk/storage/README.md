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

# Airflow TypeScript SDK storage

Object storage backends for [`@apache-airflow/ts-sdk`](../README.md), built on
[Apache OpenDAL](https://opendal.apache.org/). The SDK imports this package the first time an
`ObjectStoragePath` uses a scheme that no backend serves. A `file://` path needs no package. The
[TypeScript SDK guide](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#object-storage)
shows how to use `ObjectStoragePath`.

## Installation

Install the package and `opendal` next to the bundle on every worker:

```bash
npm install @apache-airflow/ts-sdk-storage opendal@0.49.13
```

`opendal` is a native module, so `airflow-ts-pack` leaves it out of the bundle and resolves it from
`node_modules` at run time. When the bundle holds this package, `airflow-ts-pack` prints the
install command. The Dag processor does not load `opendal`, so only workers need it.

## Schemes

| Schemes            | Service                            | Connection type         |
| ------------------ | ---------------------------------- | ----------------------- |
| `s3`, `s3a`, `s3n` | Amazon S3 and S3-compatible stores | `aws`                   |
| `gs`, `gcs`        | Google Cloud Storage               | `google_cloud_platform` |
| `abfs`, `abfss`    | Azure Data Lake Storage Gen2       | `adls`, `wasb`          |
| `memory`           | The memory of the task process     | none                    |

A `memory` path has no bucket, as in `memory:///demo/a.txt`, and its data is gone when the task ends.

## S3 connections

`s3://aws_default@bucket/key` reads the Airflow connection `aws_default` and maps it as the Amazon
provider does:

| Connection                                                                | S3 option                                      |
| ------------------------------------------------------------------------- | ---------------------------------------------- |
| login and password                                                        | `access_key_id`, `secret_access_key`           |
| extra `aws_access_key_id`, `aws_secret_access_key`                        | the same, when login or password is empty      |
| extra `aws_session_token`                                                 | `session_token`                                |
| extra `region_name`                                                       | `region` (`us-east-1` with a custom endpoint)  |
| extra `endpoint_url`, or `service_config.s3.endpoint_url`                 | `endpoint` (the `service_config` one wins)     |
| extra `role_arn` and `assume_role_kwargs` `ExternalId`, `RoleSessionName` | `role_arn`, `external_id`, `role_session_name` |

A path with no connection uses the credentials OpenDAL finds in the environment. The options of a
path (`storageOptions`) are OpenDAL option names such as `endpoint`, `region` and
`allow_anonymous`, and they override the connection.

Anything the backend cannot map fails with an `InvalidConfig` storage error that names the field,
never with a silent default. That covers `profile_name`, `session_kwargs`, `config_kwargs`, `verify`
other than `true`, `assume_role_method` other than `assume_role`, and any other service in
`service_config`. An extra field the Amazon provider does not document fails too, since OpenDAL
ignores unknown options.

## GCS connections

`gs://google_cloud_default@bucket/key` reads a `google_cloud_platform` connection:

| Connection extra                | GCS option                    |
| ------------------------------- | ----------------------------- |
| `keyfile_dict` (JSON or object) | `credential`                  |
| `key_path`                      | `credential_path`             |
| `is_anonymous`                  | `allow_anonymous`             |
| `scope` (comma separated)       | `scope` (separated by spaces) |
| `gcs.endpoint`                  | `endpoint`, for an emulator   |

`keyfile_dict`, `key_path` and `is_anonymous` exclude each other. `project` is accepted and
changes nothing for a bucket path. A path without a connection uses the credentials OpenDAL finds
in the environment. `impersonation_chain`, `key_secret_name`, `key_secret_project_id`,
`credential_config_file`, `num_retries` and any other field fail with an `InvalidConfig` storage
error that names it.

## Azure Data Lake connections

`abfs://adls_default@filesystem/key` reads an `adls` or `wasb` connection as the Azure provider
does. The file system of the path is the container:

| Connection                                               | Azure option                                  |
| -------------------------------------------------------- | --------------------------------------------- |
| host (a name or a URL), `account_name`, or a wasb login  | `account_name`, and `endpoint` as a `dfs` URL |
| extra `tenant_id`, with login and password               | `tenant_id`, `client_id` and `client_secret`  |
| password, or extra `account_key`, without a `tenant_id`  | `account_key`                                 |
| extra `shared_access_key`, ahead of the key and password | `account_key`                                 |
| extra `sas_token`                                        | `sas_token`                                   |

A `blob` host becomes its `dfs` endpoint. `connection_string`, `managed_identity_client_id`,
`workload_identity_client_id`, `workload_identity_tenant_id`, `anon`, `client_secret_auth_config`
and any other field fail with an `InvalidConfig` storage error that names it. `adl`, `az`,
`msgraph`, `sharepoint` and `sftp` paths have no backend.

## Stopping a transfer

When a task is aborted, reads and writes stop at the next chunk and nothing is committed. OpenDAL has
no way to cancel an upload, so an S3 multipart upload that was in progress can stay incomplete.
Add a bucket lifecycle rule that aborts incomplete multipart uploads.

## Custom services

`openDalBackend(service)` turns an `OpenDalService` into a `StorageBackend`. Pass it to
`registerStorageBackend` to serve another OpenDAL service.
