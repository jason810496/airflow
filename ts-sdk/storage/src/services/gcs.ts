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
  cannotUse,
  optionalString,
  parseExtra,
  ServiceConfigError,
  unknownField,
  withoutPrefix,
} from "../connection.js";

const LEGACY_PREFIX = "extra__google_cloud_platform__";

/** The extra fields that become GCS options. `project` only names the project of a bucket. */
const MAPPED_FIELDS = new Set([
  "keyfile_dict",
  "key_path",
  "scope",
  "is_anonymous",
  "project",
  "gcs.endpoint",
]);

/** Fields the Google provider reads that OpenDAL has no option for. */
const UNMAPPED_FIELDS = new Set([
  "credential_config_file",
  "impersonation_chain",
  "key_secret_name",
  "key_secret_project_id",
  "num_retries",
  "quota_project_id",
  "idp_issuer_url",
  "client_id",
  "client_secret",
  "idp_extra_parameters",
  "idp_extra_params",
]);

/**
 * Google Cloud Storage through an Airflow connection of type `google_cloud_platform`. A path
 * without a connection uses the credentials OpenDAL finds in the environment.
 */
export const gcs: OpenDalService = {
  schemes: ["gs", "gcs"],
  service: "gcs",
  connTypes: ["google_cloud_platform"],
  config(conn, container, storageOptions) {
    const config: Record<string, string> = { bucket: container };
    if (conn !== null) applyConnection(config, conn);
    addStorageOptions(config, storageOptions);
    return config;
  },
};

function applyConnection(config: Record<string, string>, conn: ConnectionResult): void {
  const extra = withoutPrefix(parseExtra(conn), LEGACY_PREFIX);
  for (const field of Object.keys(extra)) {
    if (MAPPED_FIELDS.has(field)) continue;
    throw UNMAPPED_FIELDS.has(field)
      ? cannotUse(conn, field, "gcs")
      : unknownField(conn, field, "gcs");
  }

  const keyfile = keyfileOf(conn, extra);
  const keyPath = optionalString(conn, extra, "key_path");
  const anonymous = anonymousOf(conn, extra);
  const credentials = [keyfile, keyPath, anonymous ? "is_anonymous" : undefined].filter(
    (field) => field !== undefined,
  );
  if (credentials.length > 1) {
    throw new ServiceConfigError(
      `Connection "${conn.id}" sets more than one of keyfile_dict, key_path and is_anonymous`,
    );
  }
  if (keyfile !== undefined) config["credential"] = Buffer.from(keyfile).toString("base64");
  if (keyPath !== undefined) config["credential_path"] = keyPath;
  if (anonymous) config["allow_anonymous"] = "true";

  const scope = optionalString(conn, extra, "scope");
  if (scope !== undefined) config["scope"] = scopesOf(scope);
  const endpoint = optionalString(conn, extra, "gcs.endpoint");
  if (endpoint !== undefined) config["endpoint"] = endpoint;
}

/** The key file as JSON text, from the JSON string or the object the extra holds. */
function keyfileOf(conn: ConnectionResult, extra: Record<string, unknown>): string | undefined {
  const value = extra["keyfile_dict"];
  if (value === undefined || value === null || value === "") return undefined;
  let keyfile: unknown = value;
  if (typeof value === "string") {
    try {
      keyfile = JSON.parse(value);
    } catch {
      throw new ServiceConfigError(
        `The field "keyfile_dict" of connection "${conn.id}" is not valid JSON`,
      );
    }
  }
  if (typeof keyfile !== "object" || keyfile === null || Array.isArray(keyfile)) {
    throw new ServiceConfigError(
      `The field "keyfile_dict" of connection "${conn.id}" is not a JSON object`,
    );
  }
  return JSON.stringify(keyfile);
}

function anonymousOf(conn: ConnectionResult, extra: Record<string, unknown>): boolean {
  const value = extra["is_anonymous"];
  if (value === undefined || value === null || value === "") return false;
  if (typeof value === "boolean") return value;
  if (value === "true" || value === "false") return value === "true";
  throw new ServiceConfigError(
    `The field "is_anonymous" of connection "${conn.id}" is not a boolean`,
  );
}

/** Airflow lists scopes with commas, and OpenDAL takes them separated by spaces. */
function scopesOf(scope: string): string {
  return scope
    .split(",")
    .map((part) => part.trim())
    .filter((part) => part !== "")
    .join(" ");
}
