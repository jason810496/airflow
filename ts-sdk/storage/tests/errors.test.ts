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

import { StorageError, StorageNotFoundError } from "@apache-airflow/ts-sdk";
import { describe, expect, it } from "vitest";

import { isNotFound, translateError } from "../src/errors.js";
import { envWith } from "./helpers.js";

const env = envWith();

/** An error as OpenDAL raises it: the kind is only in the message. */
function opendalError(message: string): Error {
  return Object.assign(new Error(message), { code: "GenericFailure" });
}

const S3_NOT_FOUND = opendalError(
  "NotFound (permanent) at stat, context: { service_operation: HeadObject, " +
    "uri: http://127.0.0.1:5099/demo/o/a.txt, response: Parts { status: 404, version: HTTP/1.1, " +
    'headers: {"x-amzn-requestid": "3rnrHGeWXiS1hKJICgqlNOOBJRArEH9X"} }, service: s3, path: o/a.txt }',
);

describe("translateError", () => {
  it("turns a missing path into a StorageNotFoundError that names the path", () => {
    const translated = translateError(S3_NOT_FOUND, "demo/o/a.txt", env);
    expect(translated).toBeInstanceOf(StorageNotFoundError);
    expect((translated as Error).message).toBe("Not found: demo/o/a.txt");
    expect((translated as Error).cause).toBe(S3_NOT_FOUND);
    expect(isNotFound(S3_NOT_FOUND)).toBe(true);
  });

  it("keeps the request URL, headers and request ids out of the message", () => {
    const denied = opendalError(
      "PermissionDenied (permanent) at write, context: { uri: http://s3.example/demo/x, " +
        'response: Parts { status: 403, headers: {"x-amz-id-2": "secret-host-id"} } } => ' +
        'S3Error { code: "AccessDenied", message: "Access Denied", request_id: "ABC123" }',
    );
    const message = (translateError(denied, "demo/x", env) as Error).message;
    expect(message).toContain("Permission denied: demo/x");
    expect(message).toContain("AccessDenied");
    expect(message).not.toMatch(/uri|headers|x-amz|secret-host-id|ABC123|request_id/);
  });

  it.each([
    ["AlreadyExists", "AlreadyExists"],
    ["PermissionDenied", "PermissionDenied"],
    ["ConfigInvalid", "InvalidConfig"],
    ["Unsupported", "Unsupported"],
    ["IsADirectory", "Other"],
    ["Unexpected", "Other"],
  ])("maps the OpenDAL kind %s to the code %s", (kind, code) => {
    const translated = translateError(
      opendalError(`${kind} (permanent) at copy, context: { service: s3 } => why`),
      "demo/x",
      env,
    );
    expect(translated).toBeInstanceOf(StorageError);
    expect(translated).not.toBeInstanceOf(StorageNotFoundError);
    expect((translated as StorageError).code).toBe(code);
    expect((translated as StorageError).message).toContain("(why)");
  });

  it("names an unknown kind in the message", () => {
    const translated = translateError(
      opendalError("RateLimited (temporary) at stat => slow down"),
      "demo/x",
      env,
    ) as StorageError;
    expect(translated.message).toBe("RateLimited: demo/x (slow down)");
  });

  it("returns an error that is not an OpenDAL error as it is", () => {
    const other = new TypeError("boom");
    expect(translateError(other, "demo/x", env)).toBe(other);
    expect(translateError("text", "demo/x", env)).toBe("text");
    expect(isNotFound(other)).toBe(false);
  });
});
