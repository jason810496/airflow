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

import { azdls } from "../src/services/azdls.js";
import { connection, refusal } from "./helpers.js";

const wasb = (
  extra: Record<string, unknown> | string | null,
  fields: Partial<ConnectionResult> = {},
) => connection("wasb", extra, fields);
const adls = (
  extra: Record<string, unknown> | string | null,
  fields: Partial<ConnectionResult> = {},
) => connection("adls", extra, fields);

const config = (c: ConnectionResult | null, options: Record<string, unknown> = {}) =>
  azdls.config(c, "files", options);

describe("the azdls service", () => {
  it("serves abfs and abfss for connections of type adls and wasb", () => {
    expect(azdls.schemes).toEqual(["abfs", "abfss"]);
    expect(azdls.connTypes).toEqual(["adls", "wasb"]);
    expect(azdls.service).toBe("azdls");
  });

  describe("connection mapping", () => {
    it("sets only the file system without a connection", () => {
      expect(config(null)).toEqual({ filesystem: "files" });
      expect(config(wasb(null))).toEqual({ filesystem: "files" });
    });

    it("reads a wasb login as the account and the password as its key", () => {
      expect(config(wasb({}, { login: "acct", password: "a2V5" }))).toEqual({
        filesystem: "files",
        account_name: "acct",
        account_key: "a2V5",
        endpoint: "https://acct.dfs.core.windows.net",
      });
    });

    it("turns the blob endpoint of a host into the Data Lake endpoint", () => {
      const host = "https://acct.blob.core.windows.net";
      expect(config(wasb({}, { host, login: "acct", password: "a2V5" }))).toEqual({
        filesystem: "files",
        account_name: "acct",
        account_key: "a2V5",
        endpoint: "https://acct.dfs.core.windows.net",
      });
      expect(config(wasb({}, { host: "acct.dfs.core.windows.net" }))).toEqual({
        filesystem: "files",
        account_name: "acct",
        endpoint: "https://acct.dfs.core.windows.net",
      });
    });

    it("reads the host of an adls connection as the account and the login as a client", () => {
      const fields = { host: "acct", login: "client-id", password: "client-secret" };
      expect(config(adls({ tenant_id: "tenant" }, fields))).toEqual({
        filesystem: "files",
        account_name: "acct",
        endpoint: "https://acct.dfs.core.windows.net",
        tenant_id: "tenant",
        client_id: "client-id",
        client_secret: "client-secret",
      });
    });

    it("keeps the scheme and port of a custom endpoint, which needs an account name", () => {
      const extra = { account_name: "devstoreaccount1", account_key: "a2V5" };
      expect(config(wasb(extra, { host: "http://127.0.0.1:10000" }))).toEqual({
        filesystem: "files",
        account_name: "devstoreaccount1",
        account_key: "a2V5",
        endpoint: "http://127.0.0.1:10000",
      });
    });

    it("lets account_host replace the host", () => {
      const extra = { account_host: "acct.blob.core.windows.net:8443" };
      expect(config(wasb(extra, { host: "other.blob.core.windows.net" }))).toMatchObject({
        account_name: "acct",
        endpoint: "https://acct.dfs.core.windows.net:8443",
      });
    });

    it("lets the account key and name of the extra win over the login and password", () => {
      const extra = { account_name: "named", account_key: "ZXh0cmE=" };
      expect(config(wasb(extra, { login: "acct", password: "a2V5" }))).toEqual({
        filesystem: "files",
        account_name: "named",
        account_key: "ZXh0cmE=",
        endpoint: "https://named.dfs.core.windows.net",
      });
    });

    it("reads the shared_access_key of a wasb connection as the account key", () => {
      expect(config(wasb({ shared_access_key: "a2V5" }, { login: "acct" }))).toEqual({
        filesystem: "files",
        account_name: "acct",
        account_key: "a2V5",
        endpoint: "https://acct.dfs.core.windows.net",
      });
      const legacy = wasb({ extra__wasb__shared_access_key: "a2V5" }, { login: "acct" });
      expect(config(legacy)).toMatchObject({ account_key: "a2V5" });
    });

    it("prefers the shared_access_key over the account_key and the password, as the provider does", () => {
      const extra = { shared_access_key: "c2hhcmVk", account_key: "ZXh0cmE=" };
      expect(config(wasb(extra, { login: "acct", password: "a2V5" }))).toMatchObject({
        account_key: "c2hhcmVk",
      });
    });

    it("ignores the shared_access_key of a service principal connection", () => {
      const fields = { host: "acct", login: "id", password: "secret" };
      const result = config(adls({ tenant_id: "tenant", shared_access_key: "a2V5" }, fields));
      expect(result).toMatchObject({ tenant_id: "tenant", client_secret: "secret" });
      expect(result).not.toHaveProperty("account_key");
    });

    it("maps a SAS token", () => {
      expect(config(wasb({ sas_token: "sv=2022&sig=abc" }, { login: "acct" }))).toEqual({
        filesystem: "files",
        account_name: "acct",
        endpoint: "https://acct.dfs.core.windows.net",
        sas_token: "sv=2022&sig=abc",
      });
    });

    it("reads the fields an old connection form wrote with the prefix of the type", () => {
      expect(config(wasb({ extra__wasb__sas_token: "sv=1" }, { login: "acct" }))).toMatchObject({
        sas_token: "sv=1",
      });
      const fields = { host: "acct", login: "id", password: "secret" };
      expect(config(adls({ extra__adls__tenant_id: "tenant" }, fields))).toMatchObject({
        tenant_id: "tenant",
        client_id: "id",
      });
    });

    it("merges the options of the path last, as OpenDAL option names", () => {
      expect(
        config(wasb({}, { login: "acct", password: "a2V5" }), {
          endpoint: "http://127.0.0.1:10000",
          account_key: "b3RoZXI=",
        }),
      ).toEqual({
        filesystem: "files",
        account_name: "acct",
        account_key: "b3RoZXI=",
        endpoint: "http://127.0.0.1:10000",
      });
      expect(config(null, { endpoint: "https://acct.dfs.core.windows.net" })).toEqual({
        filesystem: "files",
        endpoint: "https://acct.dfs.core.windows.net",
      });
    });

    it("sets no credential for a connection that has none, so OpenDAL finds one itself", () => {
      expect(config(adls({}, { host: "acct" }))).toEqual({
        filesystem: "files",
        account_name: "acct",
        endpoint: "https://acct.dfs.core.windows.net",
      });
    });
  });

  describe("what it refuses", () => {
    it.each([
      "connection_string",
      "managed_identity_client_id",
      "workload_identity_client_id",
      "workload_identity_tenant_id",
      "anon",
      "client_secret_auth_config",
    ])("names the field %s, which OpenDAL has no option for", (field) => {
      const message = refusal(() => config(wasb({ [field]: "x" }, { login: "acct" })));
      expect(message).toContain('"wasb_test"');
      expect(message).toContain(`"${field}"`);
      expect(message).toContain("cannot use");
    });

    it("names a field it cannot use when it has the legacy prefix", () => {
      const message = refusal(() => config(wasb({ extra__wasb__connection_string: "x" })));
      expect(message).toContain('"connection_string"');
    });

    it("names an unknown extra field, which OpenDAL would ignore", () => {
      expect(refusal(() => config(wasb({ sas_tokn: "x" })))).toContain("sas_tokn");
    });

    it("does not read the legacy prefix of another connection type", () => {
      const message = refusal(() => config(wasb({ extra__adls__sas_token: "sv=1" })));
      expect(message).toContain("extra__adls__sas_token");
    });

    it("refuses a tenant without a client ID and secret", () => {
      const message = refusal(() => config(adls({ tenant_id: "tenant" }, { host: "acct" })));
      expect(message).toContain("tenant_id");
      expect(message).toContain("client ID and secret");
      expect(
        refusal(() => config(adls({ tenant_id: "t" }, { host: "acct", login: "id" }))),
      ).toContain("client ID and secret");
    });

    it("refuses an account key without a storage account", () => {
      const message = refusal(() => config(adls({ account_key: "a2V5" })));
      expect(message).toContain("account key");
      expect(message).toContain("account_name");
    });

    it("refuses a shared_access_key without a storage account", () => {
      const message = refusal(() => config(adls({ shared_access_key: "a2V5" })));
      expect(message).toContain("account key");
      expect(message).toContain("account_name");
    });

    it("refuses a host that is not a host name or URL", () => {
      expect(refusal(() => config(wasb({}, { host: "not a host" })))).toContain("not a host name");
    });

    it("never repeats a value that could be a secret", () => {
      const secrets = { login: "acct", password: "hunter2-secret" };
      const message = refusal(() =>
        config(wasb({ sas_token: "sv=hunter2", connection_string: "hunter2" }, secrets)),
      );
      expect(message).not.toMatch(/hunter2/);
      expect(
        refusal(() => config(adls({ tenant_id: "tenant-hunter2" }, { host: "acct" }))),
      ).not.toMatch(/hunter2/);
      expect(refusal(() => config(wasb({ sas_token: 5 }, secrets)))).not.toMatch(/hunter2/);
    });

    it("refuses an extra that is not a JSON object, and one that is not JSON", () => {
      expect(refusal(() => config(wasb("not json {")))).toContain("not valid JSON");
      expect(refusal(() => config(wasb("[1]")))).toContain("not a JSON object");
    });

    it("refuses a field of the wrong type", () => {
      expect(refusal(() => config(wasb({ sas_token: 5 })))).toContain("sas_token");
      expect(refusal(() => config(wasb({ account_name: [] })))).toContain("account_name");
    });

    it("refuses a storage option that is not a string, a number or a boolean", () => {
      expect(refusal(() => config(null, { endpoint: { url: "x" } }))).toContain('"endpoint"');
    });
  });
});
