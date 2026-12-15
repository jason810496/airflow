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

import { describe, expect, it } from "vitest";

import { gcs } from "../src/services/gcs.js";
import { connection, refusal } from "./helpers.js";

const conn = (extra: Record<string, unknown> | string | null, fields = {}) =>
  connection("google_cloud_platform", extra, fields);

const config = (c: ReturnType<typeof conn> | null, options: Record<string, unknown> = {}) =>
  gcs.config(c, "bucket", options);

const KEYFILE = { type: "service_account", client_email: "sa@project.iam.gserviceaccount.com" };
const base64 = (text: string) => Buffer.from(text).toString("base64");

describe("the gcs service", () => {
  it("serves gs and gcs for connections of type google_cloud_platform", () => {
    expect(gcs.schemes).toEqual(["gs", "gcs"]);
    expect(gcs.connTypes).toEqual(["google_cloud_platform"]);
    expect(gcs.service).toBe("gcs");
  });

  describe("connection mapping", () => {
    it("sets only the bucket without a connection, so OpenDAL finds credentials itself", () => {
      expect(config(null)).toEqual({ bucket: "bucket" });
      expect(config(conn(null))).toEqual({ bucket: "bucket" });
      expect(config(conn({}))).toEqual({ bucket: "bucket" });
    });

    it("maps the key file, as a JSON string or as an object, to a base64 credential", () => {
      const expected = { bucket: "bucket", credential: base64(JSON.stringify(KEYFILE)) };
      expect(config(conn({ keyfile_dict: JSON.stringify(KEYFILE) }))).toEqual(expected);
      expect(config(conn({ keyfile_dict: KEYFILE }))).toEqual(expected);
    });

    it("maps the key path to a credential path", () => {
      expect(config(conn({ key_path: "/keys/sa.json" }))).toEqual({
        bucket: "bucket",
        credential_path: "/keys/sa.json",
      });
    });

    it("maps the scopes, which Airflow separates with commas, to a space separated list", () => {
      expect(config(conn({ scope: "https://a/auth/one, https://a/auth/two" }))).toEqual({
        bucket: "bucket",
        scope: "https://a/auth/one https://a/auth/two",
      });
    });

    it("maps is_anonymous to allow_anonymous, and false to nothing", () => {
      expect(config(conn({ is_anonymous: true }))).toEqual({
        bucket: "bucket",
        allow_anonymous: "true",
      });
      expect(config(conn({ is_anonymous: "true" }))).toMatchObject({ allow_anonymous: "true" });
      expect(config(conn({ is_anonymous: false }))).toEqual({ bucket: "bucket" });
    });

    it("maps the endpoint, which an emulator needs", () => {
      expect(config(conn({ "gcs.endpoint": "http://fake-gcs:4443" }))).toEqual({
        bucket: "bucket",
        endpoint: "http://fake-gcs:4443",
      });
    });

    it("accepts the project, which a bucket path does not need", () => {
      expect(config(conn({ project: "my-project" }))).toEqual({ bucket: "bucket" });
    });

    it("reads the fields an old connection form wrote with a prefix", () => {
      const legacy = {
        extra__google_cloud_platform__key_path: "/keys/sa.json",
        extra__google_cloud_platform__project: "my-project",
      };
      expect(config(conn(legacy))).toEqual({ bucket: "bucket", credential_path: "/keys/sa.json" });
      expect(config(conn({ ...legacy, key_path: "/keys/new.json" }))).toMatchObject({
        credential_path: "/keys/new.json",
      });
    });

    it("merges the options of the path last, as OpenDAL option names", () => {
      expect(
        config(conn({ key_path: "/keys/sa.json" }), {
          credential_path: "/keys/other.json",
          disable_vm_metadata: true,
        }),
      ).toEqual({
        bucket: "bucket",
        credential_path: "/keys/other.json",
        disable_vm_metadata: "true",
      });
      expect(config(null, { allow_anonymous: true })).toEqual({
        bucket: "bucket",
        allow_anonymous: "true",
      });
    });
  });

  describe("what it refuses", () => {
    it.each([
      "impersonation_chain",
      "key_secret_name",
      "key_secret_project_id",
      "credential_config_file",
      "num_retries",
      "quota_project_id",
      "idp_issuer_url",
    ])("names the field %s, which OpenDAL has no option for", (field) => {
      const message = refusal(() => config(conn({ [field]: "x" })));
      expect(message).toContain('"google_cloud_platform_test"');
      expect(message).toContain(`"${field}"`);
      expect(message).toContain("cannot use");
    });

    it("names a field it cannot use when it has the legacy prefix", () => {
      const message = refusal(() => config(conn({ extra__google_cloud_platform__num_retries: 5 })));
      expect(message).toContain('"num_retries"');
    });

    it("names an unknown extra field, which OpenDAL would ignore", () => {
      expect(refusal(() => config(conn({ keyfile_dikt: "{}" })))).toContain("keyfile_dikt");
      expect(refusal(() => config(conn({ "gcs.access": "read_only" })))).toContain("gcs.access");
    });

    it("refuses more than one way to authenticate", () => {
      const message = refusal(() =>
        config(conn({ keyfile_dict: KEYFILE, key_path: "/keys/sa.json" })),
      );
      expect(message).toContain("keyfile_dict, key_path and is_anonymous");
      expect(refusal(() => config(conn({ key_path: "/k", is_anonymous: true })))).toContain(
        "more than one",
      );
    });

    it("refuses a key file that is not a JSON object, without repeating it", () => {
      const secret = "private_key: hunter2";
      expect(refusal(() => config(conn({ keyfile_dict: `{ ${secret}` })))).toContain(
        "not valid JSON",
      );
      expect(refusal(() => config(conn({ keyfile_dict: `{ ${secret}` })))).not.toMatch(/hunter2/);
      expect(refusal(() => config(conn({ keyfile_dict: "[1]" })))).toContain("not a JSON object");
      expect(refusal(() => config(conn({ keyfile_dict: 5 })))).toContain("not a JSON object");
    });

    it("refuses a field of the wrong type", () => {
      expect(refusal(() => config(conn({ key_path: 5 })))).toContain("key_path");
      expect(refusal(() => config(conn({ scope: ["a"] })))).toContain("scope");
      expect(refusal(() => config(conn({ is_anonymous: "yes" })))).toContain("is_anonymous");
    });

    it("refuses an extra that is not a JSON object, and one that is not JSON", () => {
      expect(refusal(() => config(conn("not json {")))).toContain("not valid JSON");
      expect(refusal(() => config(conn("[1]")))).toContain("not a JSON object");
    });

    it("refuses a storage option that is not a string, a number or a boolean", () => {
      expect(refusal(() => config(null, { endpoint: { url: "x" } }))).toContain('"endpoint"');
    });
  });
});
