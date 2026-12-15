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

import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";

import type { ConnectionResult, StorageBackend } from "@apache-airflow/ts-sdk";
import { Operator } from "opendal";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

import { openDalBackend, type OpenDalService } from "../src/backend.js";
import { azdls } from "../src/services/azdls.js";
import { gcs } from "../src/services/gcs.js";
import { connection, envWith } from "./helpers.js";

// No emulator is available for GCS or Azure, so a local HTTP server stands in for the store: it
// answers every object request with 404 and records what OpenDAL sent. That shows the options of
// a connection reach the requests.

interface Seen {
  readonly method: string;
  readonly url: string;
  readonly authorization: string | undefined;
  readonly body: string;
}

let server: Server;
let endpoint: string;
const seen: Seen[] = [];

beforeAll(async () => {
  server = createServer((request, response) => {
    let body = "";
    request.on("data", (chunk: Buffer) => (body += chunk.toString()));
    request.on("end", () => {
      seen.push({
        method: request.method ?? "",
        url: request.url ?? "",
        authorization: request.headers.authorization,
        body,
      });
      if (request.url?.endsWith("/oauth2/v2.0/token")) {
        response.writeHead(200, { "content-type": "application/json" });
        response.end(JSON.stringify({ access_token: "sp-token", expires_in: 3600 }));
      } else {
        response.writeHead(404, { "content-type": "application/xml" });
        response.end("<Error><Code>NotFound</Code></Error>");
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  endpoint = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterAll(async () => {
  const closed = new Promise((resolve) => server.close(resolve));
  server.closeAllConnections();
  await closed;
});

beforeEach(() => {
  seen.length = 0;
});

/** Ask a store for a missing path and return the requests that reached the server. */
async function probe(
  backend: StorageBackend,
  conn: ConnectionResult | null,
  path: string,
  options: Record<string, unknown>,
): Promise<readonly Seen[]> {
  const env = envWith(conn === null ? {} : { [conn.id]: conn });
  const fs = await backend.getFs(conn?.id ?? null, options, env);
  expect(await fs.exists(path)).toBe(false);
  return seen;
}

describe("azdls", () => {
  const backend = openDalBackend(azdls);

  it("sends the SAS token of the connection in the query", async () => {
    const conn = connection("wasb", { sas_token: "sv=2022-11-02&sig=abc" }, { login: "acct" });
    const requests = await probe(backend, conn, "files/x.txt", { endpoint });
    expect(requests[0]).toMatchObject({
      method: "HEAD",
      url: "/files/x.txt?sv=2022-11-02&sig=abc",
    });
  });

  it("signs a request with the account key, which is the password of a wasb connection", async () => {
    const conn = connection(
      "wasb",
      {},
      { login: "acct", password: Buffer.from("key").toString("base64") },
    );
    const requests = await probe(backend, conn, "files/x.txt", { endpoint });
    expect(requests[0]?.url).toBe("/files/x.txt");
    expect(requests[0]?.authorization).toMatch(/^SharedKey acct:/);
  });

  it("signs a request with the shared_access_key of a wasb connection", async () => {
    const key = Buffer.from("key").toString("base64");
    const conn = connection("wasb", { shared_access_key: key }, { login: "acct" });
    const requests = await probe(backend, conn, "files/x.txt", { endpoint });
    expect(requests[0]?.authorization).toMatch(/^SharedKey acct:/);
  });

  it("gets a token for the service principal of an adls connection", async () => {
    const conn = connection(
      "adls",
      { tenant_id: "tenant" },
      { host: "acct", login: "client-id", password: "client-secret" },
    );
    const requests = await probe(backend, conn, "files/x.txt", {
      endpoint,
      authority_host: endpoint,
    });
    expect(requests[0]).toMatchObject({ method: "POST", url: "/tenant/oauth2/v2.0/token" });
    const form = new URLSearchParams(requests[0]?.body);
    expect(form.get("client_id")).toBe("client-id");
    expect(form.get("client_secret")).toBe("client-secret");
    expect(requests[1]?.authorization).toBe("Bearer sp-token");
  });

  it("asks the file system of the path for the object", async () => {
    const requests = await probe(backend, null, "other/dir/x.txt", {
      endpoint,
      account_name: "acct",
      sas_token: "sig=1",
    });
    expect(requests[0]?.url).toBe("/other/dir/x.txt?sig=1");
  });
});

describe("gcs", () => {
  const backend = openDalBackend(gcs);

  it("asks the endpoint of the connection for the object of the bucket", async () => {
    const conn = connection("google_cloud_platform", {
      "gcs.endpoint": endpoint,
      is_anonymous: true,
    });
    const requests = await probe(backend, conn, "bucket/dir/x.txt", {});
    expect(requests[0]).toMatchObject({ method: "GET", url: "/storage/v1/b/bucket/o/dir%2Fx.txt" });
    expect(requests[0]?.authorization).toBeUndefined();
  });

  it("sends the token of the options of the path as a bearer token", async () => {
    const conn = connection("google_cloud_platform", { "gcs.endpoint": endpoint });
    const requests = await probe(backend, conn, "bucket/x.txt", {
      token: "my-token",
      disable_vm_metadata: true,
      disable_config_load: true,
    });
    expect(requests[0]?.authorization).toBe("Bearer my-token");
  });
});

describe("OpenDAL builders", () => {
  const keyfile = { type: "service_account", client_email: "sa@p.iam.gserviceaccount.com" };

  it.each<[OpenDalService, ConnectionResult | null]>([
    [gcs, null],
    [gcs, connection("google_cloud_platform", { keyfile_dict: keyfile, scope: "a, b" })],
    [gcs, connection("google_cloud_platform", { key_path: "/keys/sa.json", project: "p" })],
    [gcs, connection("google_cloud_platform", { is_anonymous: true })],
    [azdls, connection("wasb", { sas_token: "sv=1" }, { login: "acct" })],
    [azdls, connection("wasb", {}, { login: "acct", password: "a2V5" })],
    [azdls, connection("adls", { tenant_id: "t" }, { host: "acct", login: "id", password: "s" })],
    [azdls, connection("adls", {}, { host: "acct.dfs.core.windows.net" })],
  ])("builds an operator for %j", (service, conn) => {
    const config = service.config(conn, "container", {});
    expect(() => new Operator(service.service, config)).not.toThrow();
  });
});
