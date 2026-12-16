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

// Tasks written as operator classes, and the order their hooks run in.
//
// `ts_operator_lifecycle` runs a task function, operator classes that render template fields before
// `preExecute`, a task that returns null, and a template that fails to render.
// `ts_operator_lifecycle_errors` fails once in `preExecute` (with a retry) and once in `postExecute`.
// `ts_operator_lifecycle_kill` sleeps in `execute`; `onKill` records what it saw when the task was
// stopped, by its execution timeout in one task and through the API in the other.
// `ts_operator_lifecycle_stub` is a Python Dag whose stub tasks run the handlers at the end of the file.
// A stub task goes through the same lifecycle runner but has no hooks and no template fields.
// The Variables `oplc_*` record what each hook saw, so a run can be checked from the API.

import { setTimeout as sleep } from "node:timers/promises";

import {
  BaseOperator,
  Bundle,
  Dag,
  defineProviderOperator,
  getClient,
  getContext,
  TaskHandler,
} from "@apache-airflow/ts-sdk";

const module = "airflow.providers.ts.example.operators";

interface EchoArgs {
  readonly message: string;
  readonly tag?: string;
  readonly stamp?: string;
  readonly labels?: readonly string[];
  readonly count?: number;
}

class Echo extends BaseOperator<EchoArgs, string> {
  private readonly phases: string[] = [];

  async preExecute(args: EchoArgs): Promise<void> {
    this.phases.push("pre");
    const { taskId } = getContext().ti;
    await getClient().setVariable(`oplc_${taskId}_pre`, args.message);
    await getClient().setVariable(`oplc_${taskId}_pre_args`, JSON.stringify(args));
  }

  execute({ message, tag }: EchoArgs): string {
    this.phases.push("execute");
    return `${tag ?? "echo"}:${message}`;
  }

  async postExecute(): Promise<void> {
    await getClient().setVariable(
      `oplc_${getContext().ti.taskId}_phases`,
      JSON.stringify([...this.phases, "post"]),
    );
  }
}

const EchoOperator = defineProviderOperator<EchoArgs, string>(
  {
    module,
    className: "EchoOperator",
    params: {
      message: { name: "message", required: true },
      tag: { name: "tag" },
      stamp: { name: "stamp" },
      labels: { name: "labels" },
      count: { name: "count" },
    },
    templateFields: ["message", "stamp", "labels", "count"],
  },
  Echo,
);

interface ProbeArgs {
  readonly message: string;
}

/** Records in `preExecute` that it ran, so a run shows whether a failed render got that far. */
class Probe extends BaseOperator<ProbeArgs, string> {
  async preExecute(): Promise<void> {
    await getClient().setVariable("oplc_bad_pre", "ran");
  }

  execute({ message }: ProbeArgs): string {
    return message;
  }
}

const ProbeOperator = defineProviderOperator<ProbeArgs, string>(
  {
    module,
    className: "ProbeOperator",
    params: { message: { name: "message", required: true } },
    templateFields: ["message"],
  },
  Probe,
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
    module,
    className: "ScaleOperator",
    params: { base: { name: "base", required: true }, factor: { name: "factor", required: true } },
  },
  Scale,
);

export const dag = new Dag("ts_operator_lifecycle", {
  queue: "typescript",
  tags: ["typescript", "operator-lifecycle"],
});
const produce = dag.task("produce", () => 3)();
dag.task("nothing", () => null)();
dag.task("scale", ScaleOperator({ base: produce, factor: 7 }))();
dag.task(
  "echo",
  EchoOperator({
    message: "run={{ run_id }}",
    tag: "echo",
    stamp: "{{ ds }}",
    labels: ["run-{{ run_id }}", "fixed"],
    count: 3,
  }),
)();
dag.task("echo_var", EchoOperator({ message: "{{ var.value.oplc_seed }}" }))();
const producedText = dag.task("produce_text", () => "{{ run_id }}")();
dag.task("echo_upstream", EchoOperator({ message: producedText }))();
dag.task("bad_template", ProbeOperator({ message: "{{ nope.missing }}" }), { retries: 0 })();

class FailPre extends BaseOperator<void, string> {
  preExecute(): void {
    throw new Error("pre failed");
  }

  async execute(): Promise<string> {
    await getClient().setVariable("oplc_fail_pre_executed", "yes");
    return "unreachable";
  }
}

class FailPost extends BaseOperator<void, string> {
  execute(): string {
    return "value";
  }

  postExecute(): void {
    throw new Error("post failed");
  }
}

const FailPreOperator = defineProviderOperator<void, string>(
  { module, className: "FailPreOperator", params: {} },
  FailPre,
);
const FailPostOperator = defineProviderOperator<void, string>(
  { module, className: "FailPostOperator", params: {} },
  FailPost,
);

export const errors = new Dag("ts_operator_lifecycle_errors", {
  queue: "typescript",
  tags: ["typescript", "operator-lifecycle"],
});
errors.task("fail_pre", FailPreOperator(), { retries: 1, retryDelay: 1 })();
errors.task("fail_post", FailPostOperator())();

interface SleeperArgs {
  readonly key: string;
}

/** Starts a "job" in `execute`, then waits on the signal. `onKill` records what it saw, and for which run. */
class Sleeper extends BaseOperator<SleeperArgs, string> {
  private jobId = "";
  private key = "";

  async execute({ key }: SleeperArgs): Promise<string> {
    this.key = key;
    this.jobId = "job-1";
    await sleep(120_000, undefined, { signal: getContext().signal });
    return "slept";
  }

  async onKill(): Promise<void> {
    const { signal, ti } = getContext();
    await getClient().setVariable(
      this.key,
      JSON.stringify({ jobId: this.jobId, aborted: signal.aborted, runId: ti.runId }),
    );
  }
}

const SleeperOperator = defineProviderOperator<SleeperArgs, string>(
  {
    module,
    className: "SleeperOperator",
    params: { key: { name: "key", required: true } },
  },
  Sleeper,
);

export const kill = new Dag("ts_operator_lifecycle_kill", {
  queue: "typescript",
  tags: ["typescript", "operator-lifecycle"],
});
kill.task("sleeper", SleeperOperator({ key: "oplc_killed" }), {
  executionTimeout: 5,
  retries: 0,
})();
kill.task("sleeper_stop", SleeperOperator({ key: "oplc_killed_stop" }), { retries: 0 })();

const bundle = new Bundle(
  dag,
  errors,
  kill,
  new TaskHandler("ts_operator_lifecycle_stub", "stub_value", () => ({ answer: 42 })),
  new TaskHandler("ts_operator_lifecycle_stub", "stub_nothing", () => null),
);
await bundle.serve();
