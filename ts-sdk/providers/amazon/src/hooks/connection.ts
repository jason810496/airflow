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

// Translates an Airflow `aws` connection into OpenDAL options. It maps the fields a plain access
// key, a session token, a region and a custom endpoint (such as moto or MinIO) need. A field that
// would change how a request is signed, and that OpenDAL has no option for, fails the task, so a
// connection never works with other credentials than the ones it names.

import type { ConnectionResult } from "@apache-airflow/ts-sdk";

const DEFAULT_REGION = "us-east-1";

/** Extra fields that choose credentials or change the signing, which this hook cannot apply yet. */
const UNSUPPORTED_FIELDS = [
  "role_arn",
  "assume_role_method",
  "assume_role_kwargs",
  "profile_name",
  "session_kwargs",
  "config_kwargs",
  "service_config",
  "verify",
] as const;

/** The OpenDAL `s3` options of a connection, without the bucket. */
export function s3Options(conn: ConnectionResult): Record<string, string> {
  const extra = parseExtra(conn);
  for (const field of UNSUPPORTED_FIELDS) {
    if (extra[field] === undefined || extra[field] === null) continue;
    if (field === "verify" && extra[field] === true) continue;
    throw new Error(
      `The TypeScript S3Hook does not support "${field}" of connection "${conn.id}" yet`,
    );
  }

  const options: Record<string, string> = {};
  const [keyId, secret] =
    conn.login && conn.password
      ? [conn.login, conn.password]
      : [text(conn, extra, "aws_access_key_id"), text(conn, extra, "aws_secret_access_key")];
  if (keyId !== undefined && secret !== undefined) {
    options["access_key_id"] = keyId;
    options["secret_access_key"] = secret;
  }
  const token = text(conn, extra, "aws_session_token");
  if (token !== undefined) options["session_token"] = token;

  const endpoint = text(conn, extra, "endpoint_url");
  if (endpoint !== undefined) options["endpoint"] = endpoint;
  const region = text(conn, extra, "region_name");
  if (region !== undefined) options["region"] = region;
  else if (endpoint !== undefined) options["region"] = DEFAULT_REGION;
  return options;
}

function parseExtra(conn: ConnectionResult): Record<string, unknown> {
  if (conn.extra === undefined || conn.extra === null || conn.extra.trim() === "") return {};
  let parsed: unknown;
  try {
    parsed = JSON.parse(conn.extra);
  } catch {
    throw new Error(`The extra of connection "${conn.id}" is not valid JSON`);
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error(`The extra of connection "${conn.id}" is not a JSON object`);
  }
  return parsed as Record<string, unknown>;
}

function text(
  conn: ConnectionResult,
  extra: Record<string, unknown>,
  field: string,
): string | undefined {
  const value = extra[field];
  if (value === undefined || value === null || value === "") return undefined;
  if (typeof value !== "string") {
    throw new Error(`The field "${field}" of connection "${conn.id}" is not a string`);
  }
  return value;
}
