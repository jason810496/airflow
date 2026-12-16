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

// The provider runner: `airflow-ts-provider-runner` starts a coordinator runtime with an empty bundle
// and a provider registry, and runs a task by the class path in its run context. These tests drive
// the runtime through a minimal in-process supervisor, as `integration.test.ts` does.

import { spawnSync } from "node:child_process";
import { createServer, type Server, type Socket } from "node:net";
import { fileURLToPath } from "node:url";

import { decode, encode } from "@msgpack/msgpack";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { SUPERVISOR_API_VERSION } from "../../src/coordinator/protocol.js";
import { startCoordinator } from "../../src/coordinator/runtime.js";
import { loadProviderRegistry, type ProviderRegistry } from "../../src/provider/registry.js";
import { parseNodeModules } from "../../src/provider-runner/run.js";
import { BaseOperator } from "../../src/sdk/base-operator.js";
import { Bundle } from "../../src/sdk/bundle.js";
import { Dag } from "../../src/sdk/dag.js";
import { defineProviderOperator } from "../../src/sdk/operator-task.js";
import { getContext } from "../../src/sdk/task.js";

const PACKAGES = fileURLToPath(new URL("../provider/fixtures/packages", import.meta.url));
const RUNNER = fileURLToPath(new URL("../../src/provider-runner/main.ts", import.meta.url));
const ECHO = "airflow.providers.ts.fake.operators.echo.EchoOperator";
const STORE = Symbol.for("airflow.ts-sdk.provider-registry");

describe("parseNodeModules", () => {
  it("reads every --node-modules directory, in order, in either spelling", () => {
    expect(
      parseNodeModules(["--node-modules", "/a", "--comm=h:1", "--node-modules=/b", "--logs=h:2"]),
    ).toEqual(["/a", "/b"]);
  });

  it("finds none when the flag is absent", () => {
    expect(parseNodeModules(["--comm=h:1", "--logs=h:2"])).toEqual([]);
  });

  it.each([[["--node-modules"]], [["--node-modules", "--comm=h:1"]]])(
    "refuses a flag without a directory: %j",
    (argv) => {
      expect(() => parseNodeModules(argv)).toThrow("--node-modules needs a directory");
    },
  );
});

describe("airflow-ts-provider-runner", () => {
  const run = (...args: string[]) =>
    spawnSync(process.execPath, ["--import", "tsx", RUNNER, ...args], { encoding: "utf8" });

  it("prints the manifest of an empty bundle for --airflow-metadata, and loads no provider", () => {
    const result = run("--airflow-metadata", "--node-modules", `${PACKAGES}/does-not-exist`);

    expect(result.status).toBe(0);
    const line = result.stdout.split("\n").find((l) => l.startsWith("__AIRFLOW_METADATA__ "));
    expect(JSON.parse(line!.slice("__AIRFLOW_METADATA__ ".length))).toEqual({
      supervisor_schema_version: SUPERVISOR_API_VERSION,
      task_handlers: {},
      dag_source_paths: {},
    });
    expect(result.stderr).toBe("");
  });

  it("fails with a usage error when it is given no node_modules directory", () => {
    const result = run("--comm=127.0.0.1:1", "--logs=127.0.0.1:1");

    expect(result.status).toBe(1);
    expect(result.stderr).toContain("airflow-ts-provider-runner needs --node-modules <dir>");
  });
});

interface Outcome {
  readonly response: Record<string, unknown> | null;
  readonly requests: { type: string; body: Record<string, unknown> }[];
  readonly logs: Record<string, unknown>[];
}

function frame(id: number, body: unknown, isResponse: boolean, error?: unknown): Buffer {
  const payload = Buffer.from(encode(isResponse ? [id, body, error ?? null] : [id, body]));
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length, 0);
  return Buffer.concat([header, payload]);
}

function listen(): Promise<{ server: Server; port: number }> {
  return new Promise((resolve) => {
    const server = createServer();
    server.listen(0, "127.0.0.1", () => {
      resolve({ server, port: (server.address() as { port: number }).port });
    });
  });
}

type Reply = (type: string, body: Record<string, unknown>) => unknown;

/** Starts the runtime on `bundle` with `registry`, sends it `startup`, and collects what it did. */
async function drive(
  startup: unknown,
  options: { bundle?: Bundle; registry?: ProviderRegistry; reply?: Reply } = {},
): Promise<Outcome> {
  const comm = await listen();
  const logs = await listen();
  const commAccepted = new Promise<Socket>((resolve) => comm.server.once("connection", resolve));
  const logsAccepted = new Promise<Socket>((resolve) => logs.server.once("connection", resolve));
  const done = startCoordinator(options.bundle ?? new Bundle(), {
    commAddr: `127.0.0.1:${comm.port}`,
    logsAddr: `127.0.0.1:${logs.port}`,
    argv: [],
    ...(options.registry && { providerRegistry: options.registry }),
  });
  const [commSocket, logsSocket] = await Promise.all([commAccepted, logsAccepted]);
  commSocket.write(frame(0, startup, true));

  let response: Outcome["response"] = null;
  const requests: Outcome["requests"] = [];
  const logChunks: Buffer[] = [];
  let pending: Buffer = Buffer.alloc(0);
  commSocket.on("data", (chunk: Buffer) => {
    pending = Buffer.concat([pending, chunk]);
    while (pending.length >= 4 && pending.length >= 4 + pending.readUInt32BE(0)) {
      const length = pending.readUInt32BE(0);
      const parts = decode(pending.subarray(4, 4 + length)) as [number, Record<string, unknown>];
      pending = pending.subarray(4 + length);
      const [id, body] = parts;
      // Two parts are a request of the runtime, three its answer to the startup frame.
      if (parts.length === 2) {
        const type = String(body["type"]);
        requests.push({ type, body });
        // Without a reply of its own, the supervisor renders every template to itself.
        const reply =
          options.reply?.(type, body) ??
          (type === "RenderTemplateFields"
            ? { type: "RenderedTemplateFieldsResult", values: body["values"] }
            : null);
        commSocket.write(frame(id, reply, true));
      } else {
        response ??= body;
      }
    }
  });
  logsSocket.on("data", (chunk: Buffer) => logChunks.push(chunk));
  const ended = new Promise<void>((resolve) => commSocket.on("end", () => resolve()));
  await Promise.all([done, ended]);
  comm.server.close();
  logs.server.close();

  const lines = Buffer.concat(logChunks).toString("utf8").split("\n").filter(Boolean);
  return {
    response,
    requests,
    logs: lines.map((line) => JSON.parse(line) as Record<string, unknown>),
  };
}

function startup(
  taskId: string,
  tiContext: Record<string, unknown> = {},
  dagId = "python_dag",
): unknown {
  return {
    type: "StartupDetails",
    ti: {
      id: "ti-1",
      dag_version_id: "dag-version-1",
      task_id: taskId,
      dag_id: dagId,
      run_id: "r1",
      try_number: 1,
      map_index: -1,
      hostname: "host",
      queue: "typescript",
    },
    dag_rel_path: "dag.py",
    bundle_info: { name: "test", version: null },
    start_date: "2026-12-15T00:00:00Z",
    ti_context: {
      max_tries: 0,
      ...tiContext,
      dag_run: {
        dag_id: dagId,
        run_id: "r1",
        run_after: "2026-12-15T00:00:00Z",
        run_type: "manual",
      },
    },
    sentry_integration: "",
  };
}

function providerOperator(classpath: string, kwargs: unknown[]): Record<string, unknown> {
  return { provider_operator: { classpath, kwargs, downstream_task_ids: {} } };
}

const literal = (name: string, value: unknown) => ({ name, kind: "literal", value });

/** A registry that holds `operators` by class path and nothing else. */
function fakeRegistry(operators: Record<string, unknown>): ProviderRegistry {
  return {
    list: () => [],
    operator: async (classpath) => {
      const operator = operators[classpath];
      if (operator === undefined) throw new Error(`No provider registers operator "${classpath}"`);
      return operator as never;
    },
    hook: async () => {
      throw new Error("no hooks");
    },
    storageBackend: async () => {
      throw new Error("no storage");
    },
  };
}

function failedWith(outcome: Outcome, message: string): void {
  expect(outcome.response).toMatchObject({ type: "TaskState", state: "failed" });
  const errors = outcome.logs.filter((record) => record["level"] === "error");
  expect(errors.map((record) => record["error"])).toContainEqual(expect.stringContaining(message));
}

beforeEach(() => {
  vi.resetModules();
  delete (globalThis as unknown as Record<symbol, unknown>)[STORE];
  vi.spyOn(console, "warn").mockImplementation(() => undefined);
});

afterEach(() => {
  vi.restoreAllMocks();
  delete (globalThis as unknown as Record<symbol, unknown>)[STORE];
});

describe("a task that no bundle declares", () => {
  it("runs the operator of a provider in node_modules by the class path in its run context", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    const outcome = await drive(
      startup("echo", providerOperator(ECHO, [literal("text", "hello")])),
      { registry },
    );

    expect(outcome.response).toMatchObject({ type: "SucceedTask" });
    expect(outcome.requests.filter((request) => request.type === "SetXCom")).toMatchObject([
      { body: { key: "return_value", value: "hello", dag_id: "python_dag", task_id: "echo" } },
    ]);
  });

  it("renders a template field before the operator runs", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    const outcome = await drive(
      startup("echo", providerOperator(ECHO, [literal("text", "run={{ run_id }}")])),
      {
        registry,
        reply: (type) =>
          type === "RenderTemplateFields"
            ? { type: "RenderedTemplateFieldsResult", values: { text: "run=r1" } }
            : null,
      },
    );

    expect(outcome.response).toMatchObject({ type: "SucceedTask" });
    expect(outcome.requests.find((request) => request.type === "SetXCom")?.body).toMatchObject({
      value: "run=r1",
    });
  });

  it("pulls the output of an upstream task into an argument", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    const outcome = await drive(
      startup(
        "echo",
        providerOperator(ECHO, [{ name: "text", kind: "xcom", task_id: "make_text" }]),
      ),
      {
        registry,
        reply: (type, body) =>
          type === "GetXCom"
            ? { type: "XComResult", key: body["key"], value: "from upstream" }
            : null,
      },
    );

    expect(outcome.requests.find((request) => request.type === "GetXCom")?.body).toMatchObject({
      task_id: "make_text",
    });
    expect(outcome.requests.find((request) => request.type === "SetXCom")?.body).toMatchObject({
      value: "from upstream",
    });
  });

  it("hands the operator the Python names read back under its TypeScript ones, and a Date for a date-time", async () => {
    class Capture extends BaseOperator<{ region: string; since: Date }, string> {
      execute(args: { region: string; since: Date }): string {
        return `${args.region} ${args.since.toISOString()} ${args.since instanceof Date}`;
      }
    }
    const Read = defineProviderOperator<{ region: string; since: Date }, string>(
      {
        module: "my_company.operators",
        className: "ReadOperator",
        params: {
          region: { name: "region_name", required: true },
          since: { name: "since", required: true, format: "date-time" },
        },
      },
      Capture,
    );
    const registry = fakeRegistry({ "my_company.operators.ReadOperator": Read });

    const outcome = await drive(
      startup(
        "read",
        providerOperator("my_company.operators.ReadOperator", [
          literal("region_name", "a"),
          {
            ...literal("since", "2026-12-01T08:30:00+00:00"),
            value_schema: { type: "string", format: "date-time" },
          },
        ]),
      ),
      { registry },
    );

    expect(outcome.response).toMatchObject({ type: "SucceedTask" });
    expect(outcome.requests.find((request) => request.type === "SetXCom")?.body).toMatchObject({
      value: "a 2026-12-01T08:30:00.000Z true",
    });
  });

  it("hands the task a context that names its Dag and task", async () => {
    let seen: unknown;
    class Probe extends BaseOperator<void, void> {
      execute(): void {
        seen = getContext();
      }
    }
    const Op = defineProviderOperator<void>(
      { module: "my_company.operators", className: "ProbeOperator", params: {} },
      Probe,
    );
    const registry = fakeRegistry({ "my_company.operators.ProbeOperator": Op });

    const outcome = await drive(
      startup("probe", providerOperator("my_company.operators.ProbeOperator", [])),
      {
        registry,
      },
    );

    expect(outcome.response).toMatchObject({ type: "SucceedTask" });
    expect(seen).toMatchObject({ ti: { dagId: "python_dag", taskId: "probe", runId: "r1" } });
  });

  it("retries an operator that throws when the task has retries left", async () => {
    class Boom extends BaseOperator<void, void> {
      execute(): void {
        throw new Error("service unavailable");
      }
    }
    const Op = defineProviderOperator<void>(
      { module: "my_company.operators", className: "BoomOperator", params: {} },
      Boom,
    );
    const registry = fakeRegistry({ "my_company.operators.BoomOperator": Op });

    const outcome = await drive(
      startup("boom", {
        ...providerOperator("my_company.operators.BoomOperator", []),
        should_retry: true,
      }),
      { registry },
    );

    expect(outcome.response).toMatchObject({ type: "RetryTask" });
    expect(outcome.response).not.toHaveProperty("retry_reason");
  });

  it("fails without a retry when no provider registers the class path, and says where to install it", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    const outcome = await drive(
      startup("lost", {
        ...providerOperator("airflow.providers.ts.missing.MissingOperator", []),
        should_retry: true,
      }),
      { registry },
    );

    failedWith(
      outcome,
      'No provider registers operator "airflow.providers.ts.missing.MissingOperator". ' +
        "Install the package that provides it where this task runs",
    );
  });

  it("fails without a retry when the run context names no operator", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    const outcome = await drive(startup("plain", { should_retry: true }), { registry });

    failedWith(
      outcome,
      "Task plain of Dag python_dag has no handler in a bundle and no provider operator in its run context",
    );
  });

  it("fails when the provider only binds an operator that Python implements", async () => {
    const Bound = defineProviderOperator<void>({
      module: "my_company.operators",
      className: "BoundOperator",
      params: {},
    });
    const registry = fakeRegistry({ "my_company.operators.BoundOperator": Bound });

    const outcome = await drive(
      startup("bound", providerOperator("my_company.operators.BoundOperator", [])),
      { registry },
    );

    failedWith(outcome, "without a TypeScript class to run");
  });

  it("fails without a retry when the run context passes an argument the operator does not take", async () => {
    const registry = await loadProviderRegistry([PACKAGES]);

    const outcome = await drive(
      startup("echo", {
        ...providerOperator(ECHO, [literal("text", "hi"), literal("region", "eu")]),
        should_retry: true,
      }),
      { registry },
    );

    failedWith(outcome, 'Argument "region" is not a parameter of EchoOperator; it takes text');
    expect(outcome.requests.filter((request) => request.type === "SetXCom")).toEqual([]);
  });

  it("still ends as removed when the runtime has no registry", async () => {
    const outcome = await drive(startup("echo", providerOperator(ECHO, [literal("text", "hi")])));

    expect(outcome.response).toMatchObject({ type: "TaskState", state: "removed" });
  });
});

describe("a task a bundle declares", () => {
  it("runs a bundle's own task even when the runtime has a registry", async () => {
    const dag = new Dag("native_dag");
    dag.task("native", async () => "from the bundle")();
    const registry = await loadProviderRegistry([PACKAGES]);

    const outcome = await drive(startup("native", {}, "native_dag"), {
      bundle: new Bundle(dag),
      registry,
    });

    expect(outcome.response).toMatchObject({ type: "SucceedTask" });
    expect(outcome.requests.find((request) => request.type === "SetXCom")?.body).toMatchObject({
      value: "from the bundle",
    });
  });

  it("reads a Dag definition's operator class arguments from the run context's provider operator", async () => {
    class Until extends BaseOperator<{ until: Date }, string> {
      execute({ until }: { until: Date }): string {
        return `${until instanceof Date} ${until.toISOString()}`;
      }
    }
    const UntilOperator = defineProviderOperator<{ until: Date }, string>(
      {
        module: "my_company.operators",
        className: "UntilOperator",
        params: { until: { name: "until", required: true, format: "date-time" } },
      },
      Until,
    );
    const dag = new Dag("native_dag");
    dag.task("wait", UntilOperator({ until: new Date("2026-12-01T08:30:00Z") }))();

    const outcome = await drive(
      startup(
        "wait",
        {
          arg_bindings: [{ name: "until", kind: "literal", value: "not read" }],
          ...providerOperator("my_company.operators.UntilOperator", [
            literal("until", "2026-12-01T08:30:00.000Z"),
          ]),
        },
        "native_dag",
      ),
      { bundle: new Bundle(dag) },
    );

    expect(outcome.response).toMatchObject({ type: "SucceedTask" });
    expect(outcome.requests.find((request) => request.type === "SetXCom")?.body).toMatchObject({
      value: "true 2026-12-01T08:30:00.000Z",
    });
  });
});
