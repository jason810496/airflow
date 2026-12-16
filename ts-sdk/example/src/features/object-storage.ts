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

// Object storage paths as XCom values, and reading and writing them.
//
// `ts_object_storage_xcom` passes a path between tasks, takes one as a literal argument and returns
// paths inside an object. `ts_object_storage_local` writes, reads, lists, copies and moves local
// files, and shows the errors of a scheme no backend serves and of a missing file.
// `ts_object_storage_memory_s3` uses the OpenDAL storage package for memory paths and for S3 against
// the `aws_default` connection, with copy, move, streaming and the error of a connection the s3
// backend cannot map.
// `ts_object_storage_services` lists the schemes the storage package serves, builds gs and abfs
// paths, and shows the errors of connections the gcs and azdls backends cannot map.
// `ts_object_storage_stub` is a Python Dag whose stub tasks run the handlers at the end of the file.

import { createHash } from "node:crypto";

import { backends } from "@apache-airflow/ts-sdk-storage";
import {
  Bundle,
  Dag,
  getClient,
  getContext,
  ObjectStoragePath,
  StorageError,
  TaskHandler,
} from "@apache-airflow/ts-sdk";

export const xcom = new Dag("ts_object_storage_xcom", {
  catchup: false,
  tags: ["typescript", "object-storage"],
  queue: "typescript",
});

const makePath = xcom.task(
  "make_path",
  async () => new ObjectStoragePath("s3://aws_default@demo/reports/a.json"),
)();

xcom.task("read_path", async ({ path }: { path: ObjectStoragePath }) => {
  const line = `path=${path} protocol=${path.protocol} connId=${path.connId} key=${path.key}`;
  console.log(line);
  return { text: path.toString(), parent: path.parent.toString(), name: path.name };
})({ path: makePath });

xcom.task("literal_path", async ({ path }: { path: ObjectStoragePath }) => {
  console.log(`literal path=${path} container=${path.container || "-"}`);
  return path.join("child.txt");
})({
  path: new ObjectStoragePath("s3://aws_default@demo/literal/", { storageOptions: { anon: true } }),
});

xcom.task("nested_paths", async () => ({
  files: [
    new ObjectStoragePath("s3://aws_default@demo/a.json"),
    new ObjectStoragePath("file:///tmp/os-demo/b.json"),
  ],
  count: 2,
}))();

export const local = new Dag("ts_object_storage_local", {
  catchup: false,
  tags: ["typescript", "object-storage"],
  queue: "typescript",
});

const listNames = async (dir: ObjectStoragePath) => {
  const names: string[] = [];
  for await (const child of dir.iterdir()) names.push(child.name);
  return names.sort();
};

const writeLocal = local.task("write_local", async () => {
  const dir = new ObjectStoragePath(`file:///tmp/os-demo/${getContext().dagRun.runId}/`);
  await dir.mkdir({ existOk: true });
  const path = dir.join("report.txt");
  await path.writeText("hello object storage");
  return path;
})();

const readLocal = local.task("read_local", async ({ path }: { path: ObjectStoragePath }) => {
  const size = (await path.stat()).size;
  const listing = await listNames(path.parent);
  console.log(
    `read: ${await path.readText()} size=${size} exists=${await path.exists()} listing=[${listing}]`,
  );
})({ path: writeLocal });

const copyMoveLocal = local.task(
  "copy_move_local",
  async ({ path }: { path: ObjectStoragePath }) => {
    const copy = path.parent.join("copy.txt");
    await path.copy(copy);
    await copy.move(path.parent.join("moved.txt"));
    const names = await listNames(path.parent);
    console.log(`after: ${names}`);
    return names;
  },
)({ path: writeLocal });
readLocal.before(copyMoveLocal);

local.task("missing_backend", async () => {
  try {
    await new ObjectStoragePath("sftp://aws_default@host/x").exists();
    return "no error";
  } catch (error) {
    console.log(String(error));
    return (error as Error).name;
  }
})();

local.task("missing_file", async ({ path }: { path: ObjectStoragePath }) => {
  const missing = path.parent.join("missing.txt");
  const exists = await missing.exists();
  const failure = await missing.readText().then(
    () => "no error",
    (error: unknown) => (error as Error).name,
  );
  console.log(`missing: exists=${exists} readText=${failure}`);
  return failure;
})({ path: writeLocal });

export const stores = new Dag("ts_object_storage_memory_s3", {
  catchup: false,
  tags: ["typescript", "object-storage"],
  queue: "typescript",
});

const MIB = 1024 * 1024;

const memoryRoundtrip = stores.task("memory_roundtrip", async () => {
  const dir = new ObjectStoragePath("memory:///demo/");
  await dir.mkdir({ existOk: true });
  await dir.join("a.txt").writeText("hello");
  const text = await dir.join("a.txt").readText();
  const size = (await dir.join("a.txt").stat()).size;
  const listing = await listNames(dir);
  console.log(`memory: ${text} size=${size} listing=[${listing}]`);
  return text === "hello" && size === 5 && listing.join() === "a.txt";
})();

const s3Write = stores.task("s3_write", async () => {
  const dir = new ObjectStoragePath(
    `s3://aws_default@demo/object-storage/${getContext().dagRun.runId}/`,
  );
  await dir.mkdir({ existOk: true });
  const path = dir.join("report.json");
  await path.writeText(JSON.stringify({ rows: 3, source: "typescript" }));
  return path;
})();

const s3Read = stores.task("s3_read", async ({ path }: { path: ObjectStoragePath }) => {
  const body = await path.readText();
  const size = (await path.stat()).size;
  const listing = await listNames(path.parent);
  console.log(`s3: ${body} size=${size} listing=[${listing}]`);
  return { body, size, listing };
})({ path: s3Write });

const s3CopyMove = stores.task("s3_copy_move", async ({ path }: { path: ObjectStoragePath }) => {
  const copy = path.parent.join("copy.json");
  await path.copy(copy);
  await copy.move(path.parent.join("moved.json"));
  const listing = await listNames(path.parent);
  console.log(`after: ${listing}`);
  return listing;
})({ path: s3Write });
s3Read.before(s3CopyMove);

const s3Missing = stores.task("s3_missing", async ({ path }: { path: ObjectStoragePath }) => {
  const missing = path.parent.join("missing.json");
  const exists = await missing.exists();
  const code = await missing.readText().then(
    () => "no error",
    (error: unknown) => (error as StorageError).code,
  );
  console.log(`missing: exists=${exists} readText=${code}`);
  return code;
})({ path: s3Write });

const s3StreamLarge = stores.task(
  "s3_stream_large",
  async ({ path }: { path: ObjectStoragePath }) => {
    const big = path.parent.join("large.bin");
    const written = createHash("sha256");
    const writer = (await big.openWrite()).getWriter();
    for (let index = 0; index < 16; index++) {
      const chunk = new Uint8Array(4 * MIB).fill(index + 1);
      written.update(chunk);
      await writer.write(chunk);
    }
    await writer.close();

    let bytes = 0;
    const read = createHash("sha256");
    const reader = (await big.openRead()).getReader();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      bytes += value.byteLength;
      read.update(value);
    }
    const peakRssMb = Math.round(process.resourceUsage().maxRSS / 1024);
    console.log(`large: bytes=${bytes} peakRssMb=${peakRssMb}`);
    await big.unlink();
    return { bytes, peakRssMb, sameContent: written.digest("hex") === read.digest("hex") };
  },
)({ path: s3Write });
s3CopyMove.before(s3StreamLarge);

const s3BadConnField = stores.task("s3_bad_conn_field", async () => {
  try {
    await new ObjectStoragePath("s3://aws_saml@demo/x").exists();
    return "no error";
  } catch (error) {
    console.log(String(error));
    return (error as Error).message;
  }
})();

stores.task(
  "record_checks",
  async (checks: {
    memory: boolean;
    read: { body: string; size: number; listing: string[] };
    moved: string[];
    missing: string;
    large: { bytes: number; peakRssMb: number; sameContent: boolean };
    badConn: string;
  }) => {
    const ok =
      checks.memory &&
      checks.read.size === checks.read.body.length &&
      checks.read.listing.join() === "report.json" &&
      checks.moved.join() === "moved.json,report.json" &&
      checks.missing === "NotFound" &&
      checks.large.bytes === 64 * MIB &&
      checks.large.sameContent &&
      checks.large.peakRssMb < 400 &&
      checks.badConn.includes("assume_role_method") &&
      checks.badConn.includes("saml");
    if (!ok) throw new Error(`object storage checks failed: ${JSON.stringify(checks)}`);
    await getClient().setVariable("ts_object_storage_memory_s3_checks", "ok");
  },
)({
  memory: memoryRoundtrip,
  read: s3Read,
  moved: s3CopyMove,
  missing: s3Missing,
  large: s3StreamLarge,
  badConn: s3BadConnField,
});

export const services = new Dag("ts_object_storage_services", {
  catchup: false,
  tags: ["typescript", "object-storage"],
  queue: "typescript",
});

const servicePaths = () => ({
  gs: new ObjectStoragePath("gs://google_cloud_default@bucket/dir/x.txt"),
  abfs: new ObjectStoragePath("abfs://adls_default@files/dir/x.txt"),
  abfss: new ObjectStoragePath("abfss://adls_default@files/dir/x.txt"),
});

const errorOf = (run: () => Promise<unknown>) =>
  run().then(
    () => "no error",
    (error: unknown) => {
      console.log(String(error));
      return `${(error as Error).name}: ${(error as Error).message}`;
    },
  );

const listServices = services.task("list_services", async () => {
  const schemes = backends.flatMap((backend) => backend.schemes);
  console.log(`schemes=${schemes}`);
  return schemes;
})();

const servicePathsTask = services.task("service_paths", async () => {
  const paths = servicePaths();
  for (const [name, path] of Object.entries(paths)) {
    console.log(
      `${name}: protocol=${path.protocol} connId=${path.connId} container=${path.container} key=${path.key}`,
    );
  }
  return paths;
})();

const unservedScheme = services.task("unserved_scheme", () =>
  errorOf(() => new ObjectStoragePath("sftp://host/x").exists()),
)();

const gcsBadConn = services.task("gcs_bad_conn_field", () =>
  errorOf(() => new ObjectStoragePath("gs://gcp_bad@bucket/x").exists()),
)();

const adlsBadConn = services.task("adls_bad_conn_field", () =>
  errorOf(() => new ObjectStoragePath("abfs://adls_bad@files/x").exists()),
)();

const wrongType = services.task("abfs_wrong_connection_type", () =>
  errorOf(() => new ObjectStoragePath("abfs://aws_default@files/x").exists()),
)();

services.task(
  "record_service_checks",
  async (checks: {
    schemes: string[];
    paths: ReturnType<typeof servicePaths>;
    unserved: string;
    gcs: string;
    adls: string;
    wrongType: string;
  }) => {
    const ok =
      checks.schemes.join() === "s3,s3a,s3n,memory,gs,gcs,abfs,abfss" &&
      checks.paths.gs.protocol === "gs" &&
      checks.paths.abfs.connId === "adls_default" &&
      checks.unserved.startsWith("NoStorageBackendError") &&
      checks.unserved.includes(
        "Schemes with a backend: file, s3, s3a, s3n, memory, gs, gcs, abfs, abfss",
      ) &&
      checks.gcs.includes("num_retries") &&
      checks.adls.includes("connection_string") &&
      checks.wrongType.includes("accepts: adls, wasb");
    if (!ok) throw new Error(`object storage service checks failed: ${JSON.stringify(checks)}`);
    await getClient().setVariable("ts_object_storage_services_checks", "ok");
  },
)({
  schemes: listServices,
  paths: servicePathsTask,
  unserved: unservedScheme,
  gcs: gcsBadConn,
  adls: adlsBadConn,
  wrongType,
});

const bundle = new Bundle(xcom, local, stores, services);
bundle.register(
  new TaskHandler("ts_object_storage_stub", "ts_make_path", async () => {
    const path = new ObjectStoragePath("s3://aws_default@demo/from-typescript/report.json");
    await path.writeText(JSON.stringify({ from: "typescript" }));
    return path;
  }),
  new TaskHandler(
    "ts_object_storage_stub",
    "ts_read_path",
    async ({ path }: { path: ObjectStoragePath }) => {
      const text = path.toString();
      console.log(`connId=${path.connId} key=${path.key} toString=${text}`);
      return { connId: path.connId, key: path.key, text };
    },
  ),
  new TaskHandler(
    "ts_object_storage_stub",
    "ts_write_back",
    async ({ path }: { path: ObjectStoragePath }) => {
      await path.parent.mkdir({ existOk: true });
      await path.writeText("written by typescript");
      return path;
    },
  ),
  new TaskHandler("ts_object_storage_stub", "ts_service_paths", async () => servicePaths()),
  new TaskHandler(
    "ts_object_storage_stub",
    "ts_literal_path",
    async ({ path }: { path: ObjectStoragePath }) => {
      console.log(`literal connId=${path.connId} container=${path.container} key=${path.key}`);
      return path.join("child.txt");
    },
  ),
);
await bundle.serve();
