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

/**
 * A connection or option that a service cannot use. A file system reports it as a storage error
 * with the code `InvalidConfig`. A message names the connection and the field, never a value that
 * could be a secret.
 */
export class ServiceConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ServiceConfigError";
  }
}

/** The error for a connection field that a backend has no option for. */
export function cannotUse(
  conn: ConnectionResult,
  field: string,
  backend: string,
): ServiceConfigError {
  return new ServiceConfigError(
    `Connection "${conn.id}" sets "${field}", which the ${backend} storage backend cannot use`,
  );
}

/** The error for an extra field that no Airflow provider documents. OpenDAL would ignore it. */
export function unknownField(
  conn: ConnectionResult,
  field: string,
  backend: string,
): ServiceConfigError {
  return new ServiceConfigError(
    `Connection "${conn.id}" has the unknown extra field "${field}" for the ${backend} storage backend`,
  );
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** The extra of a connection as an object. */
export function parseExtra(conn: ConnectionResult): Record<string, unknown> {
  if (conn.extra === undefined || conn.extra === null || conn.extra.trim() === "") return {};
  let parsed: unknown;
  try {
    parsed = JSON.parse(conn.extra);
  } catch {
    throw new ServiceConfigError(`The extra of connection "${conn.id}" is not valid JSON`);
  }
  if (!isRecord(parsed)) {
    throw new ServiceConfigError(`The extra of connection "${conn.id}" is not a JSON object`);
  }
  return parsed;
}

/**
 * `extra` with every `<prefix><name>` key renamed to `<name>`, the way providers still read the
 * extras that an old connection form wrote. A key without the prefix wins.
 */
export function withoutPrefix(
  extra: Record<string, unknown>,
  prefix: string,
): Record<string, unknown> {
  const fields: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(extra)) {
    if (name.startsWith(prefix) && name.length > prefix.length) {
      fields[name.slice(prefix.length)] ??= value;
    } else {
      fields[name] = value;
    }
  }
  return fields;
}

/** `values[field]` as a string, or `undefined` when it is missing or empty. */
export function optionalString(
  conn: ConnectionResult,
  values: Record<string, unknown>,
  field: string,
  label: string = field,
): string | undefined {
  const value = values[field];
  if (value === undefined || value === null || value === "") return undefined;
  if (typeof value !== "string") {
    throw new ServiceConfigError(`The field "${label}" of connection "${conn.id}" is not a string`);
  }
  return value;
}

/** Merge the options of a path into `config`. They use the option names of the OpenDAL service. */
export function addStorageOptions(
  config: Record<string, string>,
  options: Readonly<Record<string, unknown>>,
): void {
  for (const [name, value] of Object.entries(options)) {
    if (typeof value === "string") config[name] = value;
    else if (typeof value === "boolean" || (typeof value === "number" && Number.isFinite(value))) {
      config[name] = String(value);
    } else {
      throw new ServiceConfigError(
        `The storage option "${name}" has to be a string, a number or a boolean`,
      );
    }
  }
}
