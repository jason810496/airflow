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

import type { ConnectionResult } from "@apache-airflow/ts-sdk";

import type { OpenDalService } from "../backend.js";
import {
  addStorageOptions,
  isRecord,
  optionalString,
  parseExtra,
  ServiceConfigError,
} from "../connection.js";

const DEFAULT_REGION = "us-east-1";

/** The extra fields that become S3 options. */
const MAPPED_FIELDS = new Set([
  "aws_access_key_id",
  "aws_secret_access_key",
  "aws_session_token",
  "region_name",
  "endpoint_url",
  "role_arn",
  "assume_role_method",
  "assume_role_kwargs",
  "service_config",
  // Python reads no endpoint from it either.
  "host",
]);

/** Fields the Amazon provider reads that OpenDAL has no option for. */
const UNMAPPED_FIELDS = new Set([
  "profile_name",
  "session_kwargs",
  "config_kwargs",
  "verify",
  "assume_role_with_web_identity_federation",
  "assume_role_with_web_identity_token_file",
  "assume_role_with_web_identity_federation_audience",
]);

const ASSUME_ROLE_KWARGS: Readonly<Record<string, string>> = {
  ExternalId: "external_id",
  RoleSessionName: "role_session_name",
};

/**
 * Amazon S3 and the stores that speak its API, through an Airflow connection of type `aws`.
 * A path without a connection uses the credentials OpenDAL finds in the environment.
 */
export const s3: OpenDalService = {
  schemes: ["s3", "s3a", "s3n"],
  service: "s3",
  connTypes: ["aws"],
  config(conn, container, storageOptions) {
    const config: Record<string, string> = { bucket: container };
    if (conn !== null) applyConnection(config, conn);
    addStorageOptions(config, storageOptions);
    return config;
  },
};

function applyConnection(config: Record<string, string>, conn: ConnectionResult): void {
  const extra = parseExtra(conn);
  checkFields(conn, extra);

  const [keyId, secret] = credentials(conn, extra);
  if (keyId !== undefined && secret !== undefined) {
    config["access_key_id"] = keyId;
    config["secret_access_key"] = secret;
  }
  const sessionToken = optionalString(conn, extra, "aws_session_token");
  if (sessionToken !== undefined) config["session_token"] = sessionToken;

  const endpoint = endpointOf(conn, extra);
  if (endpoint !== undefined) config["endpoint"] = endpoint;
  const region = optionalString(conn, extra, "region_name");
  if (region !== undefined) config["region"] = region;
  else if (endpoint !== undefined) config["region"] = DEFAULT_REGION;

  applyAssumeRole(config, conn, extra);
}

function cannotUse(conn: ConnectionResult, field: string): ServiceConfigError {
  return new ServiceConfigError(
    `Connection "${conn.id}" sets "${field}", which the s3 storage backend cannot use`,
  );
}

function checkFields(conn: ConnectionResult, extra: Record<string, unknown>): void {
  for (const field of Object.keys(extra)) {
    if (MAPPED_FIELDS.has(field)) continue;
    if (UNMAPPED_FIELDS.has(field)) {
      if (field === "verify" && extra[field] === true) continue;
      throw cannotUse(conn, field);
    }
    throw new ServiceConfigError(
      `Connection "${conn.id}" has the unknown extra field "${field}" for the s3 storage backend`,
    );
  }
}

/** The login and password win over the keys in the extra, as they do in the Amazon provider. */
function credentials(
  conn: ConnectionResult,
  extra: Record<string, unknown>,
): [string | undefined, string | undefined] {
  if (conn.login && conn.password) return [conn.login, conn.password];
  return [
    optionalString(conn, extra, "aws_access_key_id"),
    optionalString(conn, extra, "aws_secret_access_key"),
  ];
}

/** The endpoint of the `s3` entry of `service_config` wins over `endpoint_url`. */
function endpointOf(conn: ConnectionResult, extra: Record<string, unknown>): string | undefined {
  const services = extra["service_config"] ?? {};
  if (!isRecord(services)) {
    throw new ServiceConfigError(
      `The field "service_config" of connection "${conn.id}" is not an object`,
    );
  }
  let own: string | undefined;
  for (const [name, settings] of Object.entries(services)) {
    if (name !== "s3") throw cannotUse(conn, `service_config.${name}`);
    if (!isRecord(settings)) {
      throw new ServiceConfigError(
        `The field "service_config.s3" of connection "${conn.id}" is not an object`,
      );
    }
    for (const field of Object.keys(settings)) {
      if (field !== "endpoint_url") throw cannotUse(conn, `service_config.s3.${field}`);
    }
    own = optionalString(conn, settings, "endpoint_url", "service_config.s3.endpoint_url");
  }
  return own ?? optionalString(conn, extra, "endpoint_url");
}

function applyAssumeRole(
  config: Record<string, string>,
  conn: ConnectionResult,
  extra: Record<string, unknown>,
): void {
  const method = extra["assume_role_method"];
  if (method !== undefined && method !== null && method !== "assume_role") {
    const value = typeof method === "string" ? `"${method}"` : "a value that is not a string";
    throw new ServiceConfigError(
      `Connection "${conn.id}" sets "assume_role_method" to ${value}, but the s3 storage backend only supports "assume_role"`,
    );
  }
  const kwargs = extra["assume_role_kwargs"] ?? {};
  if (!isRecord(kwargs)) {
    throw new ServiceConfigError(
      `The field "assume_role_kwargs" of connection "${conn.id}" is not an object`,
    );
  }
  for (const field of Object.keys(kwargs)) {
    if (!Object.hasOwn(ASSUME_ROLE_KWARGS, field))
      throw cannotUse(conn, `assume_role_kwargs.${field}`);
  }
  const roleArn = optionalString(conn, extra, "role_arn");
  if (roleArn === undefined) return;
  config["role_arn"] = roleArn;
  for (const [field, option] of Object.entries(ASSUME_ROLE_KWARGS)) {
    const value = optionalString(conn, kwargs, field, `assume_role_kwargs.${field}`);
    if (value !== undefined) config[option] = value;
  }
}
