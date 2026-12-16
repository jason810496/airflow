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

// Serializes the Dags of scripts/ci/lang_sdk_serialization/test_dags.yaml with this SDK, as
// serialize_python.py there does with Airflow's serializer, and writes them keyed by Dag id. The
// check_ts_sdk.py in that directory has compare.py run it as:
//
//   pnpm --dir ts-sdk exec tsx tests/conformance/serialize_typescript.ts <test_dags.yaml> <output.json>

import { readFileSync, writeFileSync } from "node:fs";
import { argv } from "node:process";

import { parse, type ScalarTag } from "yaml";

import { serializeDag } from "../../src/coordinator/serde.js";
import { finalizeDag } from "../../src/sdk/dag.js";
import * as deadlines from "../../src/sdk/deadlines.js";
import { callbackRef } from "../../src/sdk/python.js";
import {
  DAG_SCHEMA_FIELDS,
  SERIALIZATION_VERSION,
  TASK_SCHEMA_FIELDS,
  type SchemaField,
} from "../../src/generated/dag-schema-fields.js";
import {
  Dag,
  Label,
  RetryDecision,
  RetryPolicy,
  RetryRule,
  type DagSpec,
  type LoopRef,
  type TaskGroupOptions,
  type TaskGroupRef,
  type TaskRef,
  type TaskSpec,
} from "../../src/index.js";

interface TaskCase {
  readonly task_id: string;
  readonly group?: string;
  readonly upstream?: readonly string[];
  readonly role?: "setup" | "teardown";
  // A task that has a retry policy. Only the flag is compared, so any policy will do.
  readonly retry_policy?: boolean;
  readonly spec?: Readonly<Record<string, unknown>>;
}

// A group is its qualified id, or that id with the options of the group by their serialized names.
interface GroupCase {
  readonly id: string;
  readonly spec?: Readonly<Record<string, unknown>>;
}

interface DagCase {
  readonly dag_id: string;
  readonly spec?: Readonly<Record<string, unknown>>;
  readonly groups?: readonly (string | GroupCase)[];
  readonly tasks: readonly TaskCase[];
  readonly order_edges?: readonly (readonly [string, string, string?])[];
  readonly loops?: readonly LoopCase[];
}

interface LoopCase {
  readonly group: string;
  readonly max_iterations: number;
  readonly until?: string;
}

// A duration is already a number of seconds in this SDK's authoring API.
const TAGS: ScalarTag[] = [
  { tag: "!datetime", resolve: (value) => new Date(value) },
  { tag: "!timedelta", resolve: (value) => Number(value) },
];

/**
 * Map each schema key of a generated table to the authoring name it is set by.
 *
 * A virtual field is keyed by its authoring name instead, since its schema key names what the
 * serializer derives: `schedule` is spelled that way in both Python's `DAG()` and this SDK, but
 * its schema key is `timetable`.
 */
function authoringNames(table: Readonly<Record<string, SchemaField>>): Map<string, string> {
  return new Map(
    Object.entries(table).map(([name, field]) => [field.virtual ? name : field.key, name]),
  );
}

// These fields are hand-written on the specs, so the generated tables lack them. Their entries are
// written as test_dags.yaml does, which is how the authoring API takes them.
const DAG_NAMES = new Map([
  ...authoringNames(DAG_SCHEMA_FIELDS),
  ["params", "params"],
  ["owner_links", "ownerLinks"],
  ["access_control", "accessControl"],
  ["allowed_run_types", "allowedRunTypes"],
  ["rerun_with_latest_version", "rerunWithLatestVersion"],
  ["on_success_callback", "onSuccessCallback"],
  ["on_failure_callback", "onFailureCallback"],
  ["deadline", "deadline"],
]);
const TASK_NAMES = new Map([
  ...authoringNames(TASK_SCHEMA_FIELDS),
  ["params", "params"],
  ["executor_config", "executorConfig"],
  ["on_execute_callback", "onExecuteCallback"],
  ["on_success_callback", "onSuccessCallback"],
  ["on_failure_callback", "onFailureCallback"],
  ["on_retry_callback", "onRetryCallback"],
  ["on_skipped_callback", "onSkippedCallback"],
]);
// A group has no generated table: its options are the keys Python's TaskGroup takes.
const GROUP_NAMES = new Map([
  ["prefix_group_id", "prefixGroupId"],
  ["group_display_name", "groupDisplayName"],
  ["tooltip", "tooltip"],
  ["doc_md", "docMd"],
  ["ui_color", "uiColor"],
  ["ui_fgcolor", "uiFgColor"],
]);

// A task of this SDK has no email fields. Python writes the flags only for a task with a recipient,
// so leaving them out here matches Python's output for the cases that set them.
const NO_EMAIL_FIELDS: ReadonlySet<string> = new Set(["email_on_failure", "email_on_retry"]);

function toAuthoringSpec(
  spec: Readonly<Record<string, unknown>>,
  names: Map<string, string>,
  label: string,
): Record<string, unknown> {
  const authoring: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(spec)) {
    if (names === TASK_NAMES && NO_EMAIL_FIELDS.has(key)) continue;
    const name = names.get(key);
    if (name === undefined) throw new Error(`${label}: "${key}" is not an authoring field`);
    authoring[name] = value;
  }
  return authoring;
}

interface AlertCase {
  readonly name?: string;
  readonly reference: { readonly kind: string; readonly [key: string]: unknown };
  readonly interval: number;
  readonly callback: { readonly path: string; readonly kwargs?: Record<string, never> };
}

function buildReference(reference: AlertCase["reference"]) {
  switch (reference.kind) {
    case "dag_run_logical_date":
      return deadlines.dagRunLogicalDate();
    case "dag_run_queued_at":
      return deadlines.dagRunQueuedAt();
    case "fixed_datetime":
      return deadlines.fixedDatetime(reference["at"] as Date);
    case "average_runtime":
      return deadlines.averageRuntime({
        ...(reference["max_runs"] !== undefined && { maxRuns: reference["max_runs"] as number }),
        ...(reference["min_runs"] !== undefined && { minRuns: reference["min_runs"] as number }),
      });
    default:
      throw new Error(`no deadline reference of kind "${reference.kind}"`);
  }
}

// A callback key set to true is a function that does nothing, and a deadline alert runs a Python
// callback. A Dag with a callback function needs a queue for it, which no task shares, so the
// serialized tasks stay as Python writes them.
function withCallbacks(spec: Record<string, unknown>, isDag: boolean): Record<string, unknown> {
  const built = { ...spec };
  for (const [key, value] of Object.entries(spec)) {
    if (/^on[A-Za-z]+Callback$/.test(key) && value === true) built[key] = () => undefined;
  }
  if (spec["deadline"] !== undefined) {
    built["deadline"] = (spec["deadline"] as AlertCase[]).map((alert) => ({
      ...(alert.name !== undefined && { name: alert.name }),
      reference: buildReference(alert.reference),
      interval: alert.interval,
      callback: callbackRef(alert.callback.path, alert.callback.kwargs),
    }));
  }
  const hasFunction = ["onSuccessCallback", "onFailureCallback"].some(
    (key) => typeof built[key] === "function",
  );
  if (isDag && hasFunction) built["callbackQueue"] = "conformance";
  return built;
}

function qualifiedTaskId(task: TaskCase): string {
  return task.group === undefined ? task.task_id : `${task.group}.${task.task_id}`;
}

/** The loop a task or group sits in, given its fully qualified id: the longest loop group id above it. */
function enclosingLoopOf(id: string, loopGroupIds: ReadonlySet<string>): string | undefined {
  let found: string | undefined;
  for (let cut = id.indexOf("."); cut !== -1; cut = id.indexOf(".", cut + 1)) {
    if (loopGroupIds.has(id.slice(0, cut))) found = id.slice(0, cut);
  }
  return found;
}

/** Whether `consumer` reads `producer` from outside the loop `producer` is in. */
function isOutsideRead(
  producer: string,
  consumer: string,
  loopGroupIds: ReadonlySet<string>,
): boolean {
  const loopId = enclosingLoopOf(producer, loopGroupIds);
  return loopId !== undefined && loopId !== enclosingLoopOf(consumer, loopGroupIds);
}

function buildDag(dagCase: DagCase): Dag {
  const dag = new Dag(
    dagCase.dag_id,
    withCallbacks(toAuthoringSpec(dagCase.spec ?? {}, DAG_NAMES, dagCase.dag_id), true) as DagSpec,
  );
  const loopGroupIds = new Set((dagCase.loops ?? []).map((loop) => loop.group));
  // A group id is fully qualified, so its parent is whatever comes before the last dot.
  const groups = new Map<string, TaskGroupRef>();
  for (const entry of dagCase.groups ?? []) {
    const { id: groupId, spec } = typeof entry === "string" ? { id: entry } : entry;
    const cut = groupId.lastIndexOf(".");
    const scope = cut === -1 ? dag : groups.get(groupId.slice(0, cut))!;
    const options = toAuthoringSpec(spec ?? {}, GROUP_NAMES, `${dagCase.dag_id}.${groupId}`);
    groups.set(groupId, scope.taskGroup(groupId.slice(cut + 1), options as TaskGroupOptions));
  }

  const factories = new Map<string, (inputs: Record<string, TaskRef>) => TaskRef>();
  for (const task of dagCase.tasks) {
    const label = `${dagCase.dag_id}.${qualifiedTaskId(task)}`;
    const spec = {
      ...withCallbacks(toAuthoringSpec(task.spec ?? {}, TASK_NAMES, label), false),
      ...(task.retry_policy === true && {
        retryPolicy: RetryPolicy.rules(RetryRule.otherwise(RetryDecision.default())),
      }),
    } as TaskSpec;
    const scope = task.group === undefined ? dag : groups.get(task.group)!;
    const handler = async (_inputs: Record<string, TaskRef>) => undefined;
    const declared =
      task.role === "setup"
        ? scope.setup(task.task_id, handler, spec)
        : task.role === "teardown"
          ? scope.teardown(task.task_id, handler, spec)
          : scope.task(task.task_id, handler, spec);
    factories.set(qualifiedTaskId(task), declared);
  }
  const refs = new Map<string, TaskRef>();
  const loopRefs = new Map<string, LoopRef>();
  // A task outside a loop reads a body task through the loop's all(), so it is wired once the loop
  // exists, as is every task after it.
  const deferred: TaskCase[] = [];
  const wire = (task: TaskCase) => {
    const inputs: Record<string, TaskRef> = {};
    for (const upstream of task.upstream ?? []) {
      const ref = refs.get(upstream);
      if (!ref)
        throw new Error(`${dagCase.dag_id}: "${upstream}" has to come before its downstream`);
      inputs[`from_${upstream}`] = isOutsideRead(upstream, qualifiedTaskId(task), loopGroupIds)
        ? loopRefs.get(enclosingLoopOf(upstream, loopGroupIds)!)!.all(ref)
        : ref;
    }
    refs.set(qualifiedTaskId(task), factories.get(qualifiedTaskId(task))!(inputs));
  };
  for (const task of dagCase.tasks) {
    const readsLoop = (task.upstream ?? []).some(
      (upstream) =>
        deferred.some((each) => qualifiedTaskId(each) === upstream) ||
        isOutsideRead(upstream, qualifiedTaskId(task), loopGroupIds),
    );
    if (readsLoop) deferred.push(task);
    else wire(task);
  }
  // After the upstream edges and before the order-only ones, as test_dags.yaml says.
  for (const loop of dagCase.loops ?? []) {
    const group = groups.get(loop.group)!;
    if (loop.until === undefined) {
      loopRefs.set(loop.group, group.loop({ maxIterations: loop.max_iterations }));
    } else {
      // The gate is named after its handler.
      const until = Object.defineProperty(async () => true, "name", { value: loop.until });
      loopRefs.set(loop.group, group.loop(until, {}, { maxIterations: loop.max_iterations }));
    }
  }
  deferred.forEach(wire);
  for (const [upstream, downstream, text] of dagCase.order_edges ?? []) {
    const from = groups.get(upstream) ?? refs.get(upstream);
    const to = groups.get(downstream) ?? refs.get(downstream);
    if (!from || !to)
      throw new Error(`${dagCase.dag_id}: no node "${from ? downstream : upstream}"`);
    from.before(text === undefined ? to : Label.of(text).on(to));
  }
  return dag;
}

const [testDags, output] = argv.slice(2);
if (testDags === undefined || output === undefined) {
  throw new Error("Usage: serialize_typescript.ts <test_dags.yaml> <output.json>");
}
const { dags } = parse(readFileSync(testDags, "utf-8"), { customTags: TAGS }) as {
  dags: DagCase[];
};
/** Read the Dag, as the runtime does before serializing it, which adds each loop's gate. */
function readDag(dagCase: DagCase): Dag {
  const dag = buildDag(dagCase);
  finalizeDag(dag);
  return dag;
}

// compare.py leaves fileloc out, as it names the file a Dag was declared in, so any bundle path
// does. Airflow still needs one to load the Dag.
const serialized = Object.fromEntries(
  dags.map((dagCase) => [
    dagCase.dag_id,
    {
      __version: SERIALIZATION_VERSION,
      dag: serializeDag(readDag(dagCase), "/bundles/app/bundle.mjs", "bundle.mjs"),
    },
  ]),
);
writeFileSync(output, `${JSON.stringify(serialized, null, 2)}\n`);
