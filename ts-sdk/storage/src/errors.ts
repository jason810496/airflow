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

import type { StorageEnv, StorageErrorCode } from "@apache-airflow/ts-sdk";

/**
 * OpenDAL raises a plain `Error` with the code `GenericFailure` for everything. The kind is the
 * first word of the message: `NotFound (permanent) at stat, context: { ... } => detail`.
 */
const FAILURE = /^(\w+) \(\w+\) at [^,=]*/;

const KINDS: Readonly<Record<string, readonly [StorageErrorCode, string]>> = {
  NotFound: ["NotFound", "Not found"],
  AlreadyExists: ["AlreadyExists", "Already exists"],
  PermissionDenied: ["PermissionDenied", "Permission denied"],
  ConfigInvalid: ["InvalidConfig", "Invalid configuration"],
  Unsupported: ["Unsupported", "Not supported"],
};

const MAX_DETAIL = 300;

interface Failure {
  readonly kind: string;
  readonly detail: string;
}

function parseFailure(error: unknown): Failure | undefined {
  if (!(error instanceof Error)) return undefined;
  const match = FAILURE.exec(error.message);
  if (match === null) return undefined;
  const separator = error.message.indexOf(" => ");
  const detail =
    separator === -1
      ? ""
      : error.message
          .slice(separator + 4)
          .replace(/,?\s*request_id: "[^"]*"/g, "")
          .replace(/\s+/g, " ")
          .trim();
  return { kind: match[1] ?? "", detail: detail.slice(0, MAX_DETAIL) };
}

/** Whether `error` is an OpenDAL error for a path that does not exist. */
export function isNotFound(error: unknown): boolean {
  return parseFailure(error)?.kind === "NotFound";
}

/**
 * An OpenDAL error as the storage error of its kind, naming `path`. The `context` blob of the
 * message holds the request URL and response headers, so it stays in `cause` and out of the
 * message. Anything that is not an OpenDAL error is returned as it is.
 */
export function translateError(error: unknown, path: string, env: StorageEnv): unknown {
  const failure = parseFailure(error);
  if (failure === undefined) return error;
  const [code, text] = KINDS[failure.kind] ?? ["Other", failure.kind];
  const detail = code === "NotFound" || failure.detail === "" ? "" : ` (${failure.detail})`;
  const message = `${text}: ${path}${detail}`;
  return code === "NotFound"
    ? new env.errors.NotFound(message, { cause: error })
    : new env.errors.Storage(message, code, { cause: error });
}
