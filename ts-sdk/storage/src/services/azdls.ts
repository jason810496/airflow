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

/** The extra fields that become Data Lake options. */
const MAPPED_FIELDS = new Set([
  "account_name",
  "account_key",
  "shared_access_key",
  "sas_token",
  "tenant_id",
  "account_host",
]);

/** Fields the Azure provider reads that the Data Lake service of OpenDAL has no option for. */
const UNMAPPED_FIELDS = new Set([
  "connection_string",
  "managed_identity_client_id",
  "workload_identity_client_id",
  "workload_identity_tenant_id",
  "anon",
  "client_secret_auth_config",
]);

/**
 * Azure Data Lake Storage Gen2 through an Airflow connection of type `adls` or `wasb`, read as
 * the Azure provider reads it: with a `tenant_id` the login and password are a service principal,
 * otherwise the extra `shared_access_key` or `account_key`, or the password, is the account key.
 * A path without a connection needs the endpoint and the credentials in its options.
 */
export const azdls: OpenDalService = {
  schemes: ["abfs", "abfss"],
  service: "azdls",
  connTypes: ["adls", "wasb"],
  config(conn, container, storageOptions) {
    const config: Record<string, string> = { filesystem: container };
    if (conn !== null) applyConnection(config, conn);
    addStorageOptions(config, storageOptions);
    return config;
  },
};

function applyConnection(config: Record<string, string>, conn: ConnectionResult): void {
  const extra = withoutPrefix(parseExtra(conn), `extra__${conn.type}__`);
  for (const field of Object.keys(extra)) {
    if (MAPPED_FIELDS.has(field)) continue;
    throw UNMAPPED_FIELDS.has(field)
      ? cannotUse(conn, field, "azdls")
      : unknownField(conn, field, "azdls");
  }

  const tenantId = optionalString(conn, extra, "tenant_id");
  const host = parseHost(conn, optionalString(conn, extra, "account_host") ?? conn.host);
  const accountName =
    optionalString(conn, extra, "account_name") ?? accountNameOf(conn, host, tenantId);
  if (accountName !== undefined) config["account_name"] = accountName;
  if (host?.hostname.includes(".")) {
    config["endpoint"] = `${host.protocol}//${host.host.replace(".blob.core.", ".dfs.core.")}`;
  } else if (accountName !== undefined) {
    config["endpoint"] = `https://${accountName}.dfs.core.windows.net`;
  }

  if (tenantId !== undefined) {
    if (!conn.login || !conn.password) {
      throw new ServiceConfigError(
        `Connection "${conn.id}" sets "tenant_id", so its login and password have to be the client ID and secret`,
      );
    }
    config["tenant_id"] = tenantId;
    config["client_id"] = conn.login;
    config["client_secret"] = conn.password;
  } else {
    const accountKey =
      optionalString(conn, extra, "shared_access_key") ??
      optionalString(conn, extra, "account_key") ??
      (conn.password || undefined);
    if (accountKey !== undefined) {
      if (accountName === undefined) {
        throw new ServiceConfigError(
          `Connection "${conn.id}" has an account key but no storage account: set its host or "account_name"`,
        );
      }
      config["account_key"] = accountKey;
    }
  }
  const sasToken = optionalString(conn, extra, "sas_token");
  if (sasToken !== undefined) config["sas_token"] = sasToken;
}

/** Read a host name, or a URL, as the Azure provider does. */
function parseHost(conn: ConnectionResult, value: string | null | undefined): URL | undefined {
  if (value === undefined || value === null || value === "") return undefined;
  try {
    return new URL(value.includes("://") ? value : `https://${value}`);
  } catch {
    throw new ServiceConfigError(`The host of connection "${conn.id}" is not a host name or URL`);
  }
}

/**
 * The storage account of a connection: the first label of an endpoint, the bare host of an `adls`
 * connection, or the login of one that is not a service principal.
 */
function accountNameOf(
  conn: ConnectionResult,
  host: URL | undefined,
  tenantId: string | undefined,
): string | undefined {
  if (host !== undefined) {
    if (host.hostname.includes(".")) return host.hostname.split(".")[0];
    if (conn.type === "adls" && conn.host?.toLowerCase() === host.hostname) return host.hostname;
  }
  if (tenantId === undefined && conn.login) return conn.login;
  return undefined;
}
