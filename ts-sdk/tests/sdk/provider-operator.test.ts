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

import { describe, expect, expectTypeOf, it } from "vitest";

import { serializeDag } from "../../src/coordinator/serde.js";
import { BaseOperator } from "../../src/sdk/base-operator.js";
import { Dag, finalizeDag, getDagTaskRecords, type TaskRef } from "../../src/sdk/dag.js";
import {
  defineProviderOperator,
  getProviderOperator,
  type OperatorTask,
} from "../../src/sdk/operator-task.js";
import { RetryDecision, RetryPolicy, RetryRule } from "../../src/sdk/retry.js";

interface CreateObjectArgs {
  readonly s3Bucket?: string;
  readonly s3Key: string;
  readonly data: string;
  readonly replace?: boolean;
  readonly expiresAt?: Date;
  readonly timeout?: number;
}

// No class: Python implements the operator, and a Python worker runs the task.
const S3CreateObjectOperator = defineProviderOperator<CreateObjectArgs>({
  module: "airflow.providers.amazon.aws.operators.s3",
  className: "S3CreateObjectOperator",
  params: {
    s3Bucket: { name: "s3_bucket" },
    s3Key: { name: "s3_key", required: true },
    data: { name: "data", required: true },
    replace: { name: "replace" },
    expiresAt: { name: "expires_at", format: "date-time" },
    timeout: { name: "timeout", format: "duration-seconds" },
  },
  templateFields: ["s3_bucket", "s3_key", "data"],
});

interface PingArgs {
  readonly host: string;
}

class Ping extends BaseOperator<PingArgs, string> {
  execute({ host }: PingArgs): string {
    return host;
  }
}

// A class: TypeScript implements the operator.
const PingOperator = defineProviderOperator<PingArgs, string>(
  {
    module: "airflow.providers.ts.net.operators.ping",
    className: "PingOperator",
    params: { host: { name: "host", required: true } },
    templateFields: ["host"],
  },
  Ping,
);

const IdleOperator = defineProviderOperator<void>({
  module: "airflow.providers.amazon.aws.operators.idle",
  className: "IdleOperator",
  params: {},
});

type Json = Record<string, unknown>;
type MapOperator = { expand(inputs: Record<string, unknown>): unknown };

function serialize(dag: Dag): Map<string, Json> {
  finalizeDag(dag);
  const serialized = serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Json;
  const tasks = serialized["tasks"] as { __var: Json }[];
  return new Map(tasks.map(({ __var }) => [__var["task_id"] as string, __var]));
}

const noopCallback = (): void => undefined;

describe("a provider operator that Python implements", () => {
  it("serializes under the Python class path, as a stub that holds its arguments", () => {
    const dag = new Dag("d");
    dag.task("write", S3CreateObjectOperator({ s3Key: "runs/{{ run_id }}.json", data: "{}" }))();

    const write = serialize(dag).get("write")!;

    expect(write).toMatchObject({
      task_id: "write",
      task_type: "S3CreateObjectOperator",
      _task_module: "airflow.providers.amazon.aws.operators.s3",
      template_fields: ["s3_bucket", "s3_key", "data"],
      is_stub: true,
      language: "typescript",
    });
    expect(write).not.toHaveProperty("_operator_name");
    expect(write["_operator_kwargs"]).toEqual([
      { name: "s3_key", kind: "literal", value: "runs/{{ run_id }}.json" },
      { name: "data", kind: "literal", value: "{}" },
    ]);
  });

  it("writes the arguments by Python name, in the order the params declare them", () => {
    const dag = new Dag("d");
    dag.task(
      "write",
      S3CreateObjectOperator({ replace: true, data: "{}", s3Key: "k", s3Bucket: "reports" }),
    )();

    expect(serialize(dag).get("write")!["_operator_kwargs"]).toEqual([
      { name: "s3_bucket", kind: "literal", value: "reports" },
      { name: "s3_key", kind: "literal", value: "k" },
      { name: "data", kind: "literal", value: "{}" },
      { name: "replace", kind: "literal", value: true },
    ]);
  });

  it("writes no _arg_bindings, because Python reads the arguments from _operator_kwargs", () => {
    const dag = new Dag("d");
    dag.task("write", S3CreateObjectOperator({ s3Key: "k", data: "{}" }))();

    expect(serialize(dag).get("write")).not.toHaveProperty("_arg_bindings");
  });

  it("writes an empty argument list for an operator that takes none", () => {
    const dag = new Dag("d");
    dag.task("idle", IdleOperator())();

    expect(serialize(dag).get("idle")!["_operator_kwargs"]).toEqual([]);
  });

  describe("the queue", () => {
    it("is not the Dag's, so a worker that serves the default queue takes the task", () => {
      const dag = new Dag("d", { queue: "typescript" });
      dag.task("write", S3CreateObjectOperator({ s3Key: "k", data: "{}" }))();
      dag.task("plain", async () => 1)();

      const tasks = serialize(dag);

      expect(tasks.get("write")).not.toHaveProperty("queue");
      expect(tasks.get("plain")!["queue"]).toBe("typescript");
    });

    it("is the task's own, when the options set one", () => {
      const dag = new Dag("d", { queue: "typescript" });
      dag.task("write", S3CreateObjectOperator({ s3Key: "k", data: "{}" }), { queue: "python" })();

      expect(serialize(dag).get("write")!["queue"]).toBe("python");
    });

    it("is the Dag's for an operator that TypeScript implements", () => {
      const dag = new Dag("d", { queue: "typescript" });
      dag.task("ping", PingOperator({ host: "localhost" }))();

      expect(serialize(dag).get("ping")!["queue"]).toBe("typescript");
    });
  });

  describe("the result of an upstream task", () => {
    it("is an xcom binding of a template field, and draws the edge", () => {
      const dag = new Dag("d");
      const report = dag.task("build_report", async () => "{}")();
      dag.task("write", S3CreateObjectOperator({ s3Key: "k", data: report }))();

      const tasks = serialize(dag);

      expect(tasks.get("write")!["_operator_kwargs"]).toEqual([
        { name: "s3_key", kind: "literal", value: "k" },
        { name: "data", kind: "xcom", task_id: "build_report" },
      ]);
      expect(tasks.get("build_report")!["downstream_task_ids"]).toEqual(["write"]);
    });

    it("is rejected for an argument that is not a template field", () => {
      const dag = new Dag("d");
      const flag = dag.task("flag", async () => true)();

      expect(() =>
        S3CreateObjectOperator({ s3Key: "k", data: "{}", replace: flag as unknown as boolean }),
      ).toThrow(
        'S3CreateObjectOperator(...) argument "replace" was given the result of task "flag", ' +
          'but "replace" is not a template field',
      );
    });

    it("is rejected when it is a mapped task's", () => {
      const dag = new Dag("d");
      const numbers = dag.task("numbers", async (): Promise<number[]> => [1, 2])();
      const doubled = dag
        .task("double", async ({ n }: { n: number }) => n * 2)
        .expand({ n: numbers });

      expect(() =>
        S3CreateObjectOperator({ s3Key: "k", data: doubled as unknown as string }),
      ).toThrow('argument "data" was given the result of a mapped task, which Python cannot take');
    });

    it("is rejected when it hides inside a literal, where the Dag wires the inputs", () => {
      const dag = new Dag("d");
      const report = dag.task("build_report", async () => "{}")();

      expect(() =>
        dag.task(
          "write",
          S3CreateObjectOperator({ s3Key: "k", data: { nested: report } as unknown as string }),
        )(),
      ).toThrow('Input "data" of task "write" holds a reference to "build_report"');
    });

    it("is rejected when it reads every iteration of a loop, when the Dag is serialized", () => {
      const dag = new Dag("d");
      const body = dag.taskGroup("body");
      const produce = body.task("produce", async (): Promise<number[]> => [1, 2])();
      const double = body
        .task("double", async ({ n }: { n: number }) => n * 2)
        .expand({ n: produce });
      const loop = body.loop({ maxIterations: 2 });
      dag.task(
        "write",
        S3CreateObjectOperator({ s3Key: "k", data: loop.all(double) as unknown as string }),
      )();

      expect(() => serialize(dag)).toThrow(
        'Argument "data" of task "write" of Dag "d" reads every iteration of a loop, ' +
          "which Python cannot take as an operator argument",
      );
    });
  });

  describe("a value JSON has no type for", () => {
    it("writes a Date as its ISO string, with the date-time value_schema", () => {
      const dag = new Dag("d");
      dag.task(
        "write",
        S3CreateObjectOperator({
          s3Key: "k",
          data: "{}",
          expiresAt: new Date("2027-03-01T00:00:00Z"),
        }),
      )();

      expect(serialize(dag).get("write")!["_operator_kwargs"]).toContainEqual({
        name: "expires_at",
        kind: "literal",
        value: "2027-03-01T00:00:00.000Z",
        value_schema: { type: "string", format: "date-time" },
      });
    });

    it("writes a number of seconds with the duration-seconds value_schema", () => {
      const dag = new Dag("d");
      dag.task("write", S3CreateObjectOperator({ s3Key: "k", data: "{}", timeout: 90 }))();

      expect(serialize(dag).get("write")!["_operator_kwargs"]).toContainEqual({
        name: "timeout",
        kind: "literal",
        value: 90,
        value_schema: { type: "number", format: "duration-seconds" },
      });
    });

    it("writes a string for a date-time argument as it is, which a template can fill", () => {
      const dag = new Dag("d");
      dag.task(
        "write",
        S3CreateObjectOperator({
          s3Key: "k",
          data: "{}",
          expiresAt: "{{ ds }}" as unknown as Date,
        }),
      )();

      expect(serialize(dag).get("write")!["_operator_kwargs"]).toContainEqual({
        name: "expires_at",
        kind: "literal",
        value: "{{ ds }}",
      });
    });

    it("rejects a Date for an argument without the date-time format", () => {
      expect(() =>
        S3CreateObjectOperator({ s3Key: "k", data: new Date(0) as unknown as string }),
      ).toThrow(
        'S3CreateObjectOperator(...) argument "data" is a Date, but its params entry has no format "date-time"',
      );
    });

    it("rejects an invalid Date", () => {
      expect(() =>
        S3CreateObjectOperator({ s3Key: "k", data: "{}", expiresAt: new Date(Number.NaN) }),
      ).toThrow('argument "expiresAt" is an invalid Date');
    });

    it("rejects a value that JSON cannot carry", () => {
      expect(() => S3CreateObjectOperator({ s3Key: "k", data: 12n as unknown as string })).toThrow(
        /S3CreateObjectOperator\(\.\.\.\) argument "data" holds a bigint/,
      );
    });
  });

  describe("the task options", () => {
    it("takes the options that Airflow applies", () => {
      const dag = new Dag("d");

      dag.task("write", S3CreateObjectOperator({ s3Key: "k", data: "{}" }), {
        retries: 2,
        pool: "s3",
        executionTimeout: 30,
      })();

      expect(serialize(dag).get("write")).toMatchObject({ retries: 2, pool: "s3" });
    });

    it.each([
      ["doXcomPush", false],
      ["returnsDagResult", true],
      ["retryPolicy", RetryPolicy.rules(RetryRule.otherwise(RetryDecision.default()))],
      ["onExecuteCallback", noopCallback],
      ["onSuccessCallback", noopCallback],
      ["onFailureCallback", noopCallback],
      ["onRetryCallback", noopCallback],
      ["onSkippedCallback", noopCallback],
    ] as const)("rejects %s, which the Python worker does not apply", (option, value) => {
      const dag = new Dag("d");

      expect(() =>
        dag.task("write", S3CreateObjectOperator({ s3Key: "k", data: "{}" }), {
          [option]: value,
        }),
      ).toThrow(
        `Task "write" of Dag "d" is a S3CreateObjectOperator task, which does not apply ${option}: ` +
          "the Python worker builds the operator from its arguments and applies no other task setting",
      );
    });

    it("takes doXcomPush for an operator that TypeScript implements", () => {
      const dag = new Dag("d");

      expect(() =>
        dag.task("ping", PingOperator({ host: "localhost" }), { doXcomPush: false })(),
      ).not.toThrow();
    });
  });

  it("cannot be mapped", () => {
    const dag = new Dag("d");
    const write = dag.task("write", S3CreateObjectOperator({ s3Key: "k", data: "{}" }));

    expect(() => (write as unknown as MapOperator).expand({ data: ["a"] })).toThrow(
      "is a S3CreateObjectOperator task, which cannot be mapped",
    );
  });

  it("fails the task when a TypeScript runtime is handed it", async () => {
    const dag = new Dag("d");
    dag.task("write", S3CreateObjectOperator({ s3Key: "k", data: "{}" }))();
    const operator = getDagTaskRecords(dag).get("write")!.operator!;
    const fail = (message: string) => ({ type: "TaskState" as const, message });

    const outcome = await operator.execute({ fail } as never);

    expect(operator.lifecycle).toBeUndefined();
    expect(outcome).toEqual({
      type: "TaskState",
      message:
        "S3CreateObjectOperator is implemented in Python, so a Python worker has to run it; " +
        "do not route its queue to a TypeScript coordinator",
    });
  });

  it("types its call by the arguments of the operator", () => {
    const call = S3CreateObjectOperator;

    expectTypeOf(call).parameter(0).toMatchTypeOf<{ s3Key: unknown; data: unknown }>();
    // A Date is a literal only where the operator has a date-time argument.
    expectTypeOf<Parameters<typeof call>[0]["expiresAt"]>().toEqualTypeOf<
      Date | TaskRef | undefined
    >();
    expectTypeOf<ReturnType<typeof call>>().toEqualTypeOf<OperatorTask<unknown>>();
    const rejectsMisuse = () => {
      // @ts-expect-error a required argument is left out.
      call({ s3Key: "k" });
      // @ts-expect-error an argument takes the type its operator declares.
      call({ s3Key: 3, data: "{}" });
    };
    void rejectsMisuse;
  });
});

describe("a provider operator that TypeScript implements", () => {
  it("writes its arguments to _arg_bindings for the runtime and to _operator_kwargs", () => {
    const dag = new Dag("d");
    const host = dag.task("find_host", async () => "localhost")();
    dag.task("ping", PingOperator({ host }))();

    const ping = serialize(dag).get("ping")!;

    expect(ping).toMatchObject({
      task_type: "PingOperator",
      _task_module: "airflow.providers.ts.net.operators.ping",
      template_fields: ["host"],
      is_stub: true,
    });
    expect(ping["_arg_bindings"]).toEqual([{ name: "host", kind: "xcom", task_id: "find_host" }]);
    expect(ping["_operator_kwargs"]).toEqual([
      { name: "host", kind: "xcom", task_id: "find_host" },
    ]);
  });

  it("takes the result of a task for an argument that is not a template field", () => {
    const Scale = defineProviderOperator<{ base: number }, number>(
      {
        module: "my_company.operators",
        className: "ScaleOperator",
        params: { base: { name: "base", required: true } },
      },
      class extends BaseOperator<{ base: number }, number> {
        execute({ base }: { base: number }): number {
          return base;
        }
      },
    );
    const dag = new Dag("d");
    const base = dag.task("base", async () => 3)();

    dag.task("scale", Scale({ base }))();

    expect(serialize(dag).get("scale")!["_operator_kwargs"]).toEqual([
      { name: "base", kind: "xcom", task_id: "base" },
    ]);
  });

  it("takes a Date, which it writes as an ISO string with the date-time value_schema", () => {
    const Until = defineProviderOperator<{ until: Date }, string>(
      {
        module: "my_company.operators",
        className: "UntilOperator",
        params: { until: { name: "until", required: true, format: "date-time" } },
      },
      class extends BaseOperator<{ until: Date }, string> {
        execute(): string {
          return "";
        }
      },
    );
    const dag = new Dag("d");

    dag.task("wait", Until({ until: new Date("2027-03-01T00:00:00Z") }))();

    expect(serialize(dag).get("wait")!["_operator_kwargs"]).toEqual([
      {
        name: "until",
        kind: "literal",
        value: "2027-03-01T00:00:00.000Z",
        value_schema: { type: "string", format: "date-time" },
      },
    ]);
  });

  it("rejects a Date for an argument without the date-time format", () => {
    expect(() => PingOperator({ host: new Date(0) as never })).toThrow(
      'PingOperator(...) argument "host" is a Date, but its params entry has no format "date-time"',
    );
  });
});

describe("getProviderOperator", () => {
  it("reads back the module, the class name and the lifecycle of an operator that has a class", () => {
    const declared = getProviderOperator(PingOperator);

    expect(declared).toMatchObject({
      module: "airflow.providers.ts.net.operators.ping",
      className: "PingOperator",
      lifecycle: {
        params: { host: { name: "host", required: true } },
        templateFields: ["host"],
      },
    });
    expect(declared?.lifecycle?.create()).toBeInstanceOf(Ping);
  });

  it("creates a new instance for each run", () => {
    const { lifecycle } = getProviderOperator(PingOperator)!;

    expect(lifecycle!.create()).not.toBe(lifecycle!.create());
  });

  it("has no lifecycle for an operator that Python implements", () => {
    expect(getProviderOperator(S3CreateObjectOperator)).toMatchObject({
      className: "S3CreateObjectOperator",
    });
    expect(getProviderOperator(S3CreateObjectOperator)?.lifecycle).toBeUndefined();
  });

  it("keeps the format of an argument in the params of the lifecycle", () => {
    const Until = defineProviderOperator<{ until: Date }, string>(
      {
        module: "my_company.operators",
        className: "UntilOperator",
        params: { until: { name: "until", required: true, format: "date-time" } },
      },
      class extends BaseOperator<{ until: Date }, string> {
        execute(): string {
          return "";
        }
      },
    );

    expect(getProviderOperator(Until)?.lifecycle?.params["until"]).toEqual({
      name: "until",
      required: true,
      format: "date-time",
    });
  });

  it.each([
    ["undefined", undefined],
    ["null", null],
    ["an object", {}],
    ["a function that is not a provider operator", () => 1],
  ])("knows nothing of %s", (_label, value) => {
    expect(getProviderOperator(value)).toBeUndefined();
  });

  it("is found through the global symbol, so another copy of the SDK reads it", () => {
    const symbol = Symbol.for("airflow.ts-sdk.provider-operator");

    expect((PingOperator as unknown as Record<symbol, unknown>)[symbol]).toBeDefined();
  });
});

describe("the meta", () => {
  const meta = {
    module: "my_company.operators",
    className: "EchoOperator",
    params: { message: { name: "message" } },
  };
  const define = (changes: Record<string, unknown>) =>
    defineProviderOperator({ ...meta, ...changes } as unknown as Parameters<
      typeof defineProviderOperator
    >[0]);

  it("marks a sensor, a task that skips its downstream, and the colors of the task in the UI", () => {
    const Wait = define({
      isSensor: true,
      canSkipDownstream: true,
      uiColor: "#e8f7e4",
      uiFgcolor: "#101010",
    });
    const dag = new Dag("d");
    dag.task("wait", Wait())();

    expect(serialize(dag).get("wait")).toMatchObject({
      _is_sensor: true,
      _can_skip_downstream: true,
      ui_color: "#e8f7e4",
      ui_fgcolor: "#101010",
    });
  });

  it("writes none of them by default", () => {
    const dag = new Dag("d");
    dag.task("echo", define({})())();

    const echo = serialize(dag).get("echo")!;

    for (const key of ["_is_sensor", "_can_skip_downstream", "ui_color", "ui_fgcolor"]) {
      expect(echo).not.toHaveProperty(key);
    }
  });

  it.each([
    [
      "a format that is not known",
      { params: { message: { name: "m", format: "iso" } } },
      'the format "iso"',
    ],
    ["isSensor that is not a boolean", { isSensor: "yes" }, "needs isSensor to be a boolean"],
    [
      "canSkipDownstream that is not a boolean",
      { canSkipDownstream: 1 },
      "needs canSkipDownstream to be a boolean",
    ],
    ["uiColor that is not a string", { uiColor: 3 }, "needs uiColor to be a string"],
    ["uiFgcolor that is not a string", { uiFgcolor: false }, "needs uiFgcolor to be a string"],
  ])("rejects %s", (_name, changes, message) => {
    expect(() => define(changes)).toThrow(message);
  });

  it("rejects an operator that is neither a class nor left out", () => {
    expect(() => defineProviderOperator(meta as never, "Echo" as never)).toThrow(
      'for "EchoOperator" needs the operator class as its second argument, or none to bind an operator that Python implements',
    );
  });
});
