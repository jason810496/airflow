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

import { ServiceConfigError } from "../src/connection.js";
import { s3 } from "../src/services/s3.js";

function conn(
  extra: Record<string, unknown> | string | null,
  fields: Partial<ConnectionResult> = {},
): ConnectionResult {
  return {
    id: "aws_test",
    type: "aws",
    extra: typeof extra === "string" || extra === null ? extra : JSON.stringify(extra),
    ...fields,
  };
}

const config = (c: ConnectionResult | null, options: Record<string, unknown> = {}) =>
  s3.config(c, "bucket", options);

describe("the s3 service", () => {
  it("serves s3, s3a and s3n for connections of type aws", () => {
    expect(s3.schemes).toEqual(["s3", "s3a", "s3n"]);
    expect(s3.connTypes).toEqual(["aws"]);
    expect(s3.service).toBe("s3");
  });

  describe("connection mapping", () => {
    it("sets only the bucket without a connection, so OpenDAL finds credentials itself", () => {
      expect(config(null)).toEqual({ bucket: "bucket" });
      expect(config(conn(null))).toEqual({ bucket: "bucket" });
    });

    it("maps the login and password to the access key", () => {
      expect(config(conn({}, { login: "AKIA", password: "secret" }))).toEqual({
        bucket: "bucket",
        access_key_id: "AKIA",
        secret_access_key: "secret",
      });
    });

    it("maps the keys of the extra when the login and password are empty", () => {
      const keys = { aws_access_key_id: "extra-id", aws_secret_access_key: "extra-secret" };
      expect(config(conn(keys))).toMatchObject({
        access_key_id: "extra-id",
        secret_access_key: "extra-secret",
      });
      expect(config(conn(keys, { login: "", password: "" }))).toMatchObject({
        access_key_id: "extra-id",
      });
    });

    it("prefers the login and password over the keys of the extra", () => {
      const keys = { aws_access_key_id: "extra-id", aws_secret_access_key: "extra-secret" };
      expect(config(conn(keys, { login: "AKIA", password: "secret" }))).toMatchObject({
        access_key_id: "AKIA",
        secret_access_key: "secret",
      });
    });

    it("sets no key when only half of a pair is there", () => {
      const half = config(conn({ aws_access_key_id: "only-id" }, { login: "lonely" }));
      expect(half).toEqual({ bucket: "bucket" });
    });

    it("maps the session token", () => {
      expect(config(conn({ aws_session_token: "token" }))).toMatchObject({
        session_token: "token",
      });
    });

    it("maps the region, and defaults it to us-east-1 only with a custom endpoint", () => {
      expect(config(conn({ region_name: "eu-west-1" }))).toEqual({
        bucket: "bucket",
        region: "eu-west-1",
      });
      expect(config(conn({ endpoint_url: "http://moto:5000" }))).toEqual({
        bucket: "bucket",
        endpoint: "http://moto:5000",
        region: "us-east-1",
      });
      expect(config(conn({ endpoint_url: "http://moto:5000", region_name: "eu-west-1" }))).toEqual({
        bucket: "bucket",
        endpoint: "http://moto:5000",
        region: "eu-west-1",
      });
    });

    it("prefers the endpoint of the s3 entry of service_config", () => {
      const extra = {
        endpoint_url: "http://global:1",
        service_config: { s3: { endpoint_url: "http://s3-only:2" } },
      };
      expect(config(conn(extra))).toMatchObject({ endpoint: "http://s3-only:2" });
      expect(
        config(conn({ service_config: { s3: {} }, endpoint_url: "http://global:1" })),
      ).toMatchObject({ endpoint: "http://global:1" });
    });

    it("maps an assumed role and its external ID and session name", () => {
      const extra = {
        role_arn: "arn:aws:iam::1:role/r",
        assume_role_method: "assume_role",
        assume_role_kwargs: { ExternalId: "ext", RoleSessionName: "airflow" },
      };
      expect(config(conn(extra))).toMatchObject({
        role_arn: "arn:aws:iam::1:role/r",
        external_id: "ext",
        role_session_name: "airflow",
      });
    });

    it("accepts the host and verify true, which change nothing", () => {
      expect(config(conn({ host: "ignored", verify: true }))).toEqual({ bucket: "bucket" });
    });

    it("merges the options of the path last, as OpenDAL option names", () => {
      const merged = config(conn({ endpoint_url: "http://moto:5000" }), {
        endpoint: "http://other:1",
        allow_anonymous: true,
        enable_virtual_host_style: false,
        timeout: 30,
        root: "/prefix",
      });
      expect(merged).toMatchObject({
        endpoint: "http://other:1",
        allow_anonymous: "true",
        enable_virtual_host_style: "false",
        timeout: "30",
        root: "/prefix",
      });
    });

    it("uses the options of the path without a connection", () => {
      expect(config(null, { region: "ap-south-1" })).toEqual({
        bucket: "bucket",
        region: "ap-south-1",
      });
    });
  });

  describe("what it refuses", () => {
    const refused = (c: ConnectionResult | null, options: Record<string, unknown> = {}) => {
      try {
        config(c, options);
      } catch (error) {
        expect(error).toBeInstanceOf(ServiceConfigError);
        return (error as Error).message;
      }
      throw new Error("expected the configuration to be refused");
    };

    it.each([
      [
        "assume_role_method",
        { assume_role_method: "assume_role_with_saml" },
        "assume_role_with_saml",
      ],
      ["assume_role_method", { assume_role_method: "saml" }, "saml"],
      ["profile_name", { profile_name: "dev" }, ""],
      ["session_kwargs", { session_kwargs: { aws_access_key_id: "x" } }, ""],
      ["config_kwargs", { config_kwargs: { retries: { max_attempts: 3 } } }, ""],
      ["verify", { verify: false }, ""],
      [
        "assume_role_with_web_identity_token_file",
        { assume_role_with_web_identity_token_file: "/t" },
        "",
      ],
      ["assume_role_kwargs.Policy", { assume_role_kwargs: { Policy: "{}" } }, ""],
      ["service_config.sts", { service_config: { sts: { endpoint_url: "http://sts" } } }, ""],
      ["service_config.s3.signer", { service_config: { s3: { signer: "x" } } }, ""],
    ])("names the field %s of a connection it cannot map", (field, extra, detail) => {
      const message = refused(conn(extra));
      expect(message).toContain(`"aws_test"`);
      expect(message).toContain(field);
      expect(message).toContain(detail);
    });

    it("names an unknown extra field, which OpenDAL would ignore", () => {
      expect(refused(conn({ regon_name: "eu-west-1" }))).toContain("regon_name");
    });

    it("never repeats a value that could be a secret", () => {
      const secrets = {
        login: "AKIAHUNTER2",
        password: "hunter2-secret",
        extra: JSON.stringify({ aws_session_token: "tok-hunter2", profile_name: "p" }),
      };
      const message = refused(conn(null, secrets));
      expect(message).not.toMatch(/hunter2|AKIA/);
      expect(
        refused(conn({ region_name: 5, aws_session_token: "tok-hunter2" }, secrets)),
      ).not.toMatch(/hunter2/);
    });

    it("refuses an extra that is not a JSON object, and one that is not JSON", () => {
      expect(refused(conn("not json {"))).toContain("not valid JSON");
      expect(refused(conn("[1]"))).toContain("not a JSON object");
      expect(refused(conn("null"))).toContain("not a JSON object");
    });

    it("refuses a field of the wrong type", () => {
      expect(refused(conn({ region_name: 5 }))).toContain("region_name");
      expect(refused(conn({ service_config: "x" }))).toContain("service_config");
      expect(refused(conn({ assume_role_kwargs: [] }))).toContain("assume_role_kwargs");
      expect(refused(conn({ assume_role_method: 3 }))).toContain("assume_role_method");
    });

    it("refuses a storage option that is not a string, a number or a boolean", () => {
      expect(refused(null, { endpoint: { url: "x" } })).toContain('"endpoint"');
      expect(refused(null, { region: null })).toContain('"region"');
      expect(refused(null, { root: Number.NaN })).toContain('"root"');
    });
  });
});
