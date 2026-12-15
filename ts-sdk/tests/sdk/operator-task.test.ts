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
import { Bundle, finalizeBundleDags, getBundleTask } from "../../src/sdk/bundle.js";
import { Dag, getDagTaskInputs, getDagTaskRecords, type TaskRef } from "../../src/sdk/dag.js";
import { defineProviderOperator, type OperatorTask } from "../../src/sdk/operator-task.js";

interface EchoArgs {
  readonly message: string;
  readonly tag?: string;
}

class Echo extends BaseOperator<EchoArgs, string> {
  execute({ message, tag }: EchoArgs): string {
    return `${tag ?? "echo"}:${message}`;
  }
}

const EchoOperator = defineProviderOperator<EchoArgs, string>(
  {
    module: "my_company.operators",
    className: "EchoOperator",
    params: { message: { name: "message", required: true }, tag: { name: "tag" } },
    templateFields: ["message"],
  },
  Echo,
);

interface ScaleArgs {
  readonly base: number;
  readonly factor: number;
}

class Scale extends BaseOperator<ScaleArgs, number> {
  execute({ base, factor }: ScaleArgs): number {
    return base * factor;
  }
}

const ScaleOperator = defineProviderOperator<ScaleArgs, number>(
  {
    module: "my_company.operators",
    className: "ScaleOperator",
    params: { base: { name: "base", required: true }, factor: { name: "factor", required: true } },
  },
  Scale,
);

class Idle extends BaseOperator<void, undefined> {
  execute(): undefined {
    return undefined;
  }
}

const IdleOperator = defineProviderOperator<void, undefined>(
  { module: "my_company.operators", className: "IdleOperator", params: {} },
  Idle,
);

type Json = Record<string, unknown>;

function serialize(dag: Dag): Map<string, Json> {
  const serialized = serializeDag(dag, "", ".") as Json;
  const tasks = serialized["tasks"] as { __var: Json }[];
  return new Map(tasks.map(({ __var }) => [__var["task_id"] as string, __var]));
}

describe("defineProviderOperator", () => {
  it("adds a task that is placed by calling the factory dag.task returns", () => {
    const dag = new Dag("d");

    const echo = dag.task("echo", EchoOperator({ message: "hi" }))();

    expect(echo).toMatchObject({ dagId: "d", taskId: "echo" });
    expect(dag.taskIds).toEqual(["echo"]);
  });

  it("wires an upstream result and a literal as the task's inputs", () => {
    const dag = new Dag("d");
    const produce = dag.task("produce", () => 3)();

    const scale = dag.task("scale", ScaleOperator({ base: produce, factor: 7 }))();

    expect(getDagTaskInputs(dag).get("scale")).toEqual({ base: produce, factor: 7 });
    const tasks = serialize(dag);
    expect(tasks.get("produce")!["downstream_task_ids"]).toEqual(["scale"]);
    expect(tasks.get("scale")!["_arg_bindings"]).toEqual([
      { name: "base", kind: "xcom", task_id: "produce" },
      { name: "factor", kind: "literal", value: 7 },
    ]);
    expect(scale.taskId).toBe("scale");
  });

  it("serializes the task under the operator's Python identity and template fields", () => {
    const dag = new Dag("d", { queue: "typescript" });
    dag.task("echo", EchoOperator({ message: "run={{ run_id }}", tag: "t" }))();

    const echo = serialize(dag).get("echo")!;

    expect(echo).toMatchObject({
      task_id: "echo",
      task_type: "EchoOperator",
      _task_module: "my_company.operators",
      template_fields: ["message"],
      language: "typescript",
      is_stub: true,
    });
    expect(echo).not.toHaveProperty("_operator_name");
    expect(echo["_arg_bindings"]).toEqual([
      { name: "message", kind: "literal", value: "run={{ run_id }}" },
      { name: "tag", kind: "literal", value: "t" },
    ]);
  });

  it("writes no template fields for an operator that names none", () => {
    const dag = new Dag("d");
    dag.task("scale", ScaleOperator({ base: 1, factor: 2 }))();

    expect(serialize(dag).get("scale")!["template_fields"]).toEqual([]);
  });

  it("leaves out an optional argument that is undefined", () => {
    const dag = new Dag("d");
    dag.task("echo", EchoOperator({ message: "hi", tag: undefined }))();

    expect(serialize(dag).get("echo")!["_arg_bindings"]).toEqual([
      { name: "message", kind: "literal", value: "hi" },
    ]);
  });

  it("takes no arguments for an operator that declares none", () => {
    const dag = new Dag("d");

    dag.task("idle", IdleOperator())();

    expect(dag.taskIds).toEqual(["idle"]);
    expect(serialize(dag).get("idle")).not.toHaveProperty("_arg_bindings");
  });

  it("is a task of the bundle that the runtime runs through the lifecycle", () => {
    const dag = new Dag("d");
    dag.task("echo", EchoOperator({ message: "hi" }))();
    const bundle = new Bundle(dag);

    const task = getBundleTask(bundle, "d", "echo");

    expect(task).toMatchObject({ kind: "operator", dag });
    const operator = getDagTaskRecords(dag).get("echo")!.operator!;
    expect(operator.lifecycle!.create()).toBeInstanceOf(Echo);
    expect(operator.lifecycle!.create()).not.toBe(operator.lifecycle!.create());
    expect(operator.lifecycle!.params).toEqual({
      message: { name: "message", required: true },
      tag: { name: "tag" },
    });
    expect(operator.lifecycle!.templateFields).toEqual(["message"]);
  });

  it("keeps an operator's hooks off the task, which only carries what the runtime reads", () => {
    const dag = new Dag("d");
    dag.task("echo", EchoOperator({ message: "hi" }))();

    const record = getDagTaskRecords(dag).get("echo")!;

    expect(record.fn).toBeUndefined();
    expect(record.operator).toMatchObject({ operatorName: "EchoOperator", takesNoInputs: true });
  });

  it("is complete once the factory is called", () => {
    const dag = new Dag("d");
    dag.task("echo", EchoOperator({ message: "hi" }))();

    expect(() => finalizeBundleDags(new Bundle(dag))).not.toThrow();
  });

  it("takes the scheduling options of any task", () => {
    const dag = new Dag("d");

    dag.task("echo", EchoOperator({ message: "hi" }), {
      retries: 2,
      executionTimeout: 30,
      queue: "typescript",
    })();

    expect(serialize(dag).get("echo")).toMatchObject({
      retries: 2,
      execution_timeout: 30,
      queue: "typescript",
    });
  });

  it("rejects inputs on the factory, because the task took its arguments already", () => {
    const dag = new Dag("d");
    const factory = dag.task("echo", EchoOperator({ message: "hi" })) as unknown as (
      inputs: object,
    ) => TaskRef;

    expect(() => factory({ message: "again" })).toThrow(
      'Task "echo" of Dag "d" is a EchoOperator task, which takes no inputs',
    );
  });

  it("requires a task id", () => {
    const dag = new Dag("d");

    expect(() => dag.task(EchoOperator({ message: "hi" }), { retries: 1 })).toThrow(
      'A EchoOperator task of Dag "d" has no taskId; name it with dag.task("my_task", EchoOperator({ ... }))',
    );
  });

  it("takes its id from the options, as any operator task does", () => {
    const dag = new Dag("d");

    dag.task(EchoOperator({ message: "hi" }), { taskId: "echo_from_options" })();

    expect(dag.taskIds).toEqual(["echo_from_options"]);
  });

  it("draws an edge once and rejects a task that is called twice", () => {
    const dag = new Dag("d");
    const factory = dag.task("echo", EchoOperator({ message: "hi" }));
    factory();

    expect(() => factory()).toThrow('Task "echo" of Dag "d" was already called');
  });

  it("lets two tasks share one operator task", () => {
    const dag = new Dag("d");
    const echo = EchoOperator({ message: "hi" });

    dag.task("first", echo)();
    dag.task("second", echo)();

    expect(dag.taskIds).toEqual(["first", "second"]);
  });

  it("rejects an upstream result of another Dag", () => {
    const other = new Dag("other");
    const foreign = other.task("produce", () => 3)();
    const dag = new Dag("d");

    expect(() => dag.task("scale", ScaleOperator({ base: foreign, factor: 7 }))()).toThrow(
      'Input "base" of task "scale" comes from Dag "other", not "d"',
    );
  });

  it("types its call by the arguments of the operator", () => {
    const dag = new Dag("d");
    const produce = dag.task("produce", () => 3)();
    const scaled = dag.task("scale", ScaleOperator({ base: produce, factor: 7 }))();

    expectTypeOf(scaled).toEqualTypeOf<TaskRef<number>>();
    expectTypeOf(EchoOperator({ message: "hi" })).toEqualTypeOf<OperatorTask<string>>();
    // @ts-expect-error -- the call must supply each required argument.
    const missing = () => ScaleOperator({ base: 1 });
    // @ts-expect-error -- a literal must match its argument's type.
    const wrongType = () => ScaleOperator({ base: "one", factor: 7 });
    void missing;
    void wrongType;
  });

  describe("the call", () => {
    it("rejects an argument the operator does not declare", () => {
      expect(() => EchoOperator({ message: "hi", colour: "red" } as unknown as EchoArgs)).toThrow(
        'Unknown argument "colour" for EchoOperator(...); it takes message, tag',
      );
    });

    it("rejects a required argument it leaves out", () => {
      expect(() => EchoOperator({ tag: "t" } as unknown as EchoArgs)).toThrow(
        'EchoOperator(...) needs the argument "message"',
      );
      expect(() => EchoOperator({ message: undefined } as unknown as EchoArgs)).toThrow(
        'EchoOperator(...) needs the argument "message"',
      );
    });

    it.each([
      ["a string", "hi"],
      ["an array", []],
      ["null", null],
    ])("rejects %s in place of the arguments", (_name, value) => {
      expect(() => EchoOperator(value as unknown as EchoArgs)).toThrow(
        "EchoOperator(...) takes one object naming its arguments",
      );
    });

    it("rejects a task reference in place of the arguments", () => {
      const dag = new Dag("d");
      const produce = dag.task("produce", () => 3)();

      expect(() => EchoOperator(produce as unknown as EchoArgs)).toThrow(
        "EchoOperator(...) takes one object naming its arguments",
      );
    });

    it("rejects an argument named like something every object has", () => {
      expect(() => EchoOperator({ message: "hi", toString: "x" } as unknown as EchoArgs)).toThrow(
        'Unknown argument "toString" for EchoOperator(...)',
      );
    });

    it("rejects a reference to an upstream hidden in a literal, when the Dag wires it", () => {
      const dag = new Dag("d");
      const produce = dag.task("produce", () => 3)();

      expect(() =>
        dag.task("echo", EchoOperator({ message: { nested: produce } as unknown as string }))(),
      ).toThrow('Input "message" of task "echo" holds a reference to "produce"');
    });

    it("rejects a value JSON cannot carry when the Dag is serialized", () => {
      const dag = new Dag("d");
      dag.task("echo", EchoOperator({ message: new Date(0) as unknown as string }))();

      expect(() => serialize(dag)).toThrow(
        /Input "message" of task "echo" of Dag "d" holds a Date/,
      );
    });
  });

  describe("the meta", () => {
    const meta = {
      module: "my_company.operators",
      className: "EchoOperator",
      params: { message: { name: "message" } },
    };
    const define = (changes: Record<string, unknown>, operator: unknown = Echo) =>
      defineProviderOperator(
        { ...meta, ...changes } as unknown as Parameters<typeof defineProviderOperator>[0],
        operator as typeof Echo,
      );

    it.each([
      ["no meta object", undefined, "takes the operator's meta object"],
      ["no module", { module: "" }, "needs the Python module of the operator"],
      [
        "no class name",
        { className: "" },
        'meta of "my_company.operators" needs the Python className',
      ],
      ["no params", { params: undefined }, 'meta of "EchoOperator" needs params'],
      [
        "an argument without a Python name",
        { params: { message: {} } },
        'needs the Python name of argument "message"',
      ],
      [
        "two arguments with one Python name",
        { params: { a: { name: "x" }, b: { name: "x" } } },
        'gives two arguments the Python name "x"',
      ],
      [
        "a template field that is not a Python name",
        { templateFields: ["msg"] },
        "templateFields that are not the Python name of an argument; the names are message",
      ],
      [
        "template fields that are not an array",
        { templateFields: "message" },
        "templateFields that are not the Python name of an argument",
      ],
    ])("rejects %s", (_name, changes, message) => {
      const define2 = () =>
        changes === undefined
          ? defineProviderOperator(undefined as never, Echo)
          : define(changes as Record<string, unknown>);

      expect(define2).toThrow(message);
    });

    it("rejects an operator that is not a class", () => {
      expect(() => define({}, null)).toThrow(
        'for "EchoOperator" needs the operator class as its second argument',
      );
    });

    it("keeps what it read, so a later change to the meta does not reach the operator", () => {
      const params = { message: { name: "message", required: true } };
      const templateFields = ["message"];
      const Copy = defineProviderOperator<{ message: string }, string>(
        { module: "my_company.operators", className: "CopyOperator", params, templateFields },
        class extends BaseOperator<{ message: string }, string> {
          execute({ message }: { message: string }): string {
            return message;
          }
        },
      );
      params.message.name = "changed";
      templateFields.push("changed");
      const dag = new Dag("d");
      dag.task("copy", Copy({ message: "hi" }))();

      const operator = getDagTaskRecords(dag).get("copy")!.operator!;
      expect(operator.lifecycle!.params).toEqual({ message: { name: "message", required: true } });
      expect(Object.isFrozen(operator.lifecycle!.params)).toBe(true);
      expect(serialize(dag).get("copy")!["template_fields"]).toEqual(["message"]);
    });

    it("names an argument by its Python name, apart from its TypeScript name", () => {
      const Bash = defineProviderOperator<{ bashCommand: string }, string>(
        {
          module: "my_company.operators",
          className: "BashOperator",
          params: { bashCommand: { name: "bash_command", required: true } },
          templateFields: ["bash_command"],
        },
        class extends BaseOperator<{ bashCommand: string }, string> {
          execute({ bashCommand }: { bashCommand: string }): string {
            return bashCommand;
          }
        },
      );
      const dag = new Dag("d");
      dag.task("bash", Bash({ bashCommand: "echo hi" }))();

      expect(serialize(dag).get("bash")).toMatchObject({
        template_fields: ["bash_command"],
        _arg_bindings: [{ name: "bashCommand", kind: "literal", value: "echo hi" }],
      });
    });
  });

  it("fails the task if the runtime calls execute() instead of the lifecycle", async () => {
    const dag = new Dag("d");
    dag.task("echo", EchoOperator({ message: "hi" }))();
    const operator = getDagTaskRecords(dag).get("echo")!.operator!;
    const fail = (message: string) => ({ type: "TaskState" as const, message });

    const outcome = await operator.execute({ fail } as never);

    expect(outcome).toEqual({
      type: "TaskState",
      message: "EchoOperator runs through the operator lifecycle, not execute()",
    });
  });
});
