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
import { describe, expect, it } from "vitest";

import { s3Options } from "../src/hooks/connection.js";

function connection(fields: Partial<ConnectionResult> = {}, extra?: unknown): ConnectionResult {
  return {
    id: "aws_test",
    type: "aws",
    ...fields,
    ...(extra === undefined
      ? {}
      : { extra: typeof extra === "string" ? extra : JSON.stringify(extra) }),
  };
}

describe("s3Options", () => {
  it("maps the login and password to an access key", () => {
    expect(s3Options(connection({ login: "AKIA", password: "secret" }))).toEqual({
      access_key_id: "AKIA",
      secret_access_key: "secret",
    });
  });

  it("reads the access key from the extra when the login or password is empty", () => {
    const extra = { aws_access_key_id: "FROM_EXTRA", aws_secret_access_key: "extra-secret" };

    expect(s3Options(connection({ login: "AKIA" }, extra))).toEqual({
      access_key_id: "FROM_EXTRA",
      secret_access_key: "extra-secret",
    });
  });

  it("lets the login and password win over the extra", () => {
    const extra = { aws_access_key_id: "FROM_EXTRA", aws_secret_access_key: "extra-secret" };

    expect(s3Options(connection({ login: "AKIA", password: "secret" }, extra))).toEqual({
      access_key_id: "AKIA",
      secret_access_key: "secret",
    });
  });

  it("sets no credentials for a connection that has none, so OpenDAL reads the environment", () => {
    expect(s3Options(connection())).toEqual({});
    expect(s3Options(connection({ login: "AKIA" }))).toEqual({});
  });

  it("maps the session token, the region and the endpoint", () => {
    const extra = {
      aws_session_token: "token",
      region_name: "eu-west-1",
      endpoint_url: "http://localhost:5555",
    };

    expect(s3Options(connection({ login: "k", password: "s" }, extra))).toEqual({
      access_key_id: "k",
      secret_access_key: "s",
      session_token: "token",
      region: "eu-west-1",
      endpoint: "http://localhost:5555",
    });
  });

  it("uses us-east-1 for a custom endpoint without a region, and no region without both", () => {
    expect(s3Options(connection({}, { endpoint_url: "http://moto:5000" }))).toEqual({
      endpoint: "http://moto:5000",
      region: "us-east-1",
    });
    expect(s3Options(connection({}, {}))).not.toHaveProperty("region");
  });

  it.each(["", null, "{}"])("reads an empty extra %j as no extra", (extra) => {
    expect(s3Options({ id: "c", type: "aws", extra })).toEqual({});
  });

  it.each([
    "role_arn",
    "assume_role_method",
    "assume_role_kwargs",
    "profile_name",
    "session_kwargs",
    "config_kwargs",
    "service_config",
    "verify",
  ])("refuses the field %s, which would change the credentials or the signing", (field) => {
    expect(() => s3Options(connection({}, { [field]: "x" }))).toThrow(
      `The TypeScript S3Hook does not support "${field}" of connection "aws_test" yet`,
    );
  });

  it("accepts verify when it is true, which is the default", () => {
    expect(s3Options(connection({}, { verify: true }))).toEqual({});
  });

  it("ignores a field that does not change how a request is signed", () => {
    expect(s3Options(connection({}, { host: "x", extra_note: 1 }))).toEqual({});
  });

  it("refuses an extra that is not a JSON object", () => {
    expect(() => s3Options(connection({}, "not json"))).toThrow(
      'The extra of connection "aws_test" is not valid JSON',
    );
    expect(() => s3Options(connection({}, "[1]"))).toThrow(
      'The extra of connection "aws_test" is not a JSON object',
    );
  });

  it("refuses a field that is not a string, without printing its value", () => {
    expect(() => s3Options(connection({}, { region_name: 5 }))).toThrow(
      'The field "region_name" of connection "aws_test" is not a string',
    );
  });
});
