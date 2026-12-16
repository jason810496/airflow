#!/usr/bin/env node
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

// Codegen for the Dag authoring fields of `DagSpec` and `TaskSpec`.
//
// Reads the vendored Dag serialization schema (`schema/dag-schema.json`, kept
// in sync with `airflow-core/src/airflow/serialization/schema.json` by the
// `sync-ts-sdk-schemas` prek hook) and emits
// `src/generated/dag-schema-fields.ts`: the two field interfaces plus the
// table of schema keys and defaults the serializer needs.
//
// Field selection mirrors the Go SDK's `TaskSpec` generator
// (`go-sdk/bundle/bundlev1/gen`), as decision 12 of
// `go-sdk/adr/0008-native-dag-interface.md` requires of every Lang SDK. Every scalar
// property of the "operator" definition becomes a task field, in schema
// order, unless one of these rules skips it:
//
//   - "_"-prefixed keys are serializer internals (_task_module, _is_mapped, ...),
//     except _task_display_name, which Python's task_display_name argument sets
//   - keys in the definition's "required" list are written by the serializer
//     itself (task_type, ui_color, ...)
//   - "has_on_*" keys are flags derived from Python callbacks, not settable
//   - non-scalar keys (arrays, objects, anyOf, refs other than timedelta and
//     datetime) cannot be expressed as a scalar authoring field, unless
//     TASK_FIELD_TYPES gives the SDK's own type for the key
//   - EXCLUDED_TASK_FIELDS entries are Python-only concerns, documented per key
//
// A new scalar key added to the schema therefore shows up in the regenerated
// file — visible in its diff — or must gain an EXCLUDED_TASK_FIELDS entry,
// instead of going silently missing. Dag-level fields come from the curated
// DAG_FIELDS allowlist instead, matching Go's hand-written `DagSpec`, but
// their types and defaults are still read from the schema so an allowlist
// entry cannot outlive the key it names, and every other eligible "dag" key
// has to be named in EXCLUDED_DAG_FIELDS or UNEXPRESSIBLE_DAG_FIELDS so an
// allowlist cannot quietly skip a new one either.
//
// Three things differ from the Go generator, because TypeScript expresses
// them directly and Go cannot:
//
//   - Optionality is `?`, so a boolean whose schema default is true needs no
//     pointer to tell "unset" from an explicit false.
//   - `number` covers both integer and floating-point schema types, so
//     retry_exponential_backoff needs no per-key type override.
//   - Identity is positional — `new Dag(dagId)` and `dag.task(taskId, ...)` —
//     so dag_id and task_id stay serializer-owned here rather than being
//     re-exposed as spec fields the way Go's `TaskId` is.
//
// Names are the schema key in camelCase, matching the SDK's existing `dagId` /
// `taskId` spelling. Unlike Go, no initialism table is needed: TypeScript
// camelCase lowercases an acronym tail (`docMd`, `doXcomPush`).

import console from "node:console";
import { readFileSync, writeFileSync, mkdirSync } from "node:fs";
import { dirname, join } from "node:path";
import process from "node:process";
import { fileURLToPath, pathToFileURL } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = join(HERE, "..");
const SCHEMA_PATH = join(ROOT, "schema/dag-schema.json");
const OUT_PATH = join(ROOT, "src/generated/dag-schema-fields.ts");

/**
 * Version the serializer stamps into a serialized Dag's `__version`.
 *
 * The schema cannot supply it: its root `allOf` only constrains `__version` to
 * a positive integer. A core bump therefore has to be mirrored here by hand,
 * and `airflow-core/tests/unit/serialization/test_ts_sdk_serialization_version.py`
 * fails until it is.
 */
export const SERIALIZATION_VERSION = 3;

/**
 * Scalar "operator" keys deliberately kept off `TaskSpec`, each with the
 * reason. Every other eligible scalar key becomes a field, so an entry that no
 * longer matches an eligible schema key fails generation and the list cannot
 * go stale.
 */
export const EXCLUDED_TASK_FIELDS = {
  doc: "legacy doc attribute; the UI renders Markdown, so only doc_md is exposed",
  doc_json: "legacy doc attribute; the UI renders Markdown, so only doc_md is exposed",
  doc_yaml: "legacy doc attribute; the UI renders Markdown, so only doc_md is exposed",
  doc_rst: "legacy doc attribute; the UI renders Markdown, so only doc_md is exposed",
  allow_nested_operators:
    "Python runtime concern: warns when an operator executes inside another operator",
  multiple_outputs: "TaskFlow (@task) dict-unpacking concern, meaningless outside Python",
  start_from_trigger:
    "deferrable-operator machinery; its start_trigger_args counterpart is an object the spec cannot express",
  is_setup: "written by the serializer from the setup() verb",
  is_teardown: "written by the serializer from the teardown() verb",
  has_retry_policy:
    "set by the serializer from the hand-written retryPolicy field, so an author cannot set the flag",
  map_index_template:
    "a Jinja template no other language renders; an instance sets its label with getClient().setRenderedMapIndex",
  email_on_failure:
    "a Lang SDK task has no email fields; a failure email is a callbackRef to a notifier such as SmtpNotifier",
  email_on_retry:
    "a Lang SDK task has no email fields; a retry email is a callbackRef to a notifier such as SmtpNotifier",
};

/**
 * Doc comments for task fields whose schema key does not say how to use them,
 * by schema key. A key that is not a selected field fails generation.
 */
export const TASK_FIELD_DOCS = {
  on_failure_fail_dagrun: "Fail the Dag run when this teardown fails. Only a teardown may set it.",
};

/**
 * Eligible "operator" keys the spec cannot express, each with the shape that
 * stops it. Checked the same way as {@link EXCLUDED_TASK_FIELDS}: an entry that
 * no longer matches fails generation, and so does an eligible key that is in
 * neither list.
 *
 * Without this, a key changing shape — `{"type": "boolean"}` becoming
 * `{"anyOf": [...]}` — would delete its `TaskSpec` field, and every
 * `dag.task(..., { thatField })` already written would start failing as an
 * unknown option.
 */
export const UNEXPRESSIBLE_TASK_FIELDS = {
  params: "an object of arbitrary shape; declared by hand in dag.ts as Params, written by serde.ts",
  executor_config:
    "a dict of arbitrary shape; declared by hand in dag.ts as ExecutorConfig, written by serde.ts",
  template_ext: "an array; an operator's templated file extensions are its own",
  template_fields_renderers: "a dict; an operator's field renderers are its own",
  downstream_task_ids: "an array holding the graph, which the Dag builds from its wiring",
  partial_kwargs:
    "an object; dynamic task mapping, which serde.ts writes from the task's mapping call",
  expand_input:
    "an object; dynamic task mapping, which serde.ts writes from the task's mapping call",
  render_template_as_native_obj: "an anyOf the generator cannot narrow to one type",
  start_trigger_args: "an object; deferrable-operator machinery",
  callback_defs: "an object of Python callback references, which the SDK writes from the callbacks",
};

/**
 * Task keys the schema types too loosely to map, which the SDK types itself: the `tsType` of the
 * field and the `schemaType` that tells the serializer how to write it. Checked like
 * {@link UNEXPRESSIBLE_TASK_FIELDS}: an entry that matches no schema key fails generation, and a
 * key in this list is never also in that one.
 */
export const TASK_FIELD_TYPES = {
  inlets: {
    tsType: "readonly AssetLike[]",
    schemaType: "assets",
    doc: "Assets, aliases and references the task reads.",
  },
  outlets: {
    tsType: "readonly AssetLike[]",
    schemaType: "assets",
    doc: "Assets and aliases the task produces. Airflow shows them in the Dag's dependencies.",
  },
};

/**
 * SDK types a `tsType` override may name, with the module the generated file
 * imports each from. A name no field uses is not imported.
 */
export const TS_TYPE_IMPORTS = {
  AssetLike: "../sdk/assets.js",
  Timetable: "../sdk/timetable.js",
};

/**
 * The Dag-level allowlist, in the order the fields are emitted.
 *
 * Hand-curated rather than derived, matching Go's `DagSpec`: the "dag"
 * definition mixes authoring options with bundle bookkeeping (fileloc,
 * bundle_name, ...) and structure the SDK builds itself (tasks, task_group,
 * edge_info), and no mechanical rule separates the two. Types and defaults
 * still come from the schema, so an entry naming a key the schema dropped
 * fails generation.
 *
 * `tsType` overrides the type for a key the schema types too loosely to map.
 * `mapsTo` marks a virtual field: one the authoring surface offers and the
 * serializer lowers onto a schema key of a different shape. A `tsType` that
 * names an SDK type is imported from {@link TS_TYPE_IMPORTS}.
 */
export const DAG_FIELDS = [
  {
    name: "schedule",
    mapsTo: "timetable",
    tsType: "string | Timetable",
    schemaType: "string",
    doc: 'When the Dag runs: `"@once"`, `"@continuous"`, a cron expression or preset, a `Timetable`, or unset for no schedule. The serializer sends a string as it is and Airflow builds the timetable from it.',
  },
  { key: "description" },
  { key: "start_date" },
  { key: "end_date" },
  // The schema declares a bare array with no item type, so it cannot say this.
  { key: "tags", tsType: "readonly string[]", schemaType: "string[]" },
  { key: "dag_display_name" },
  { key: "doc_md" },
  { key: "max_active_tasks" },
  { key: "max_active_runs" },
  { key: "max_consecutive_failed_dag_runs" },
  { key: "dagrun_timeout" },
  { key: "catchup" },
  { key: "fail_fast" },
  { key: "render_template_as_native_obj" },
  { key: "disable_bundle_versioning" },
  { key: "is_paused_upon_creation" },
];

/**
 * Scalar "dag" keys deliberately kept off `DagSpec`, each with the reason.
 * Checked like {@link EXCLUDED_TASK_FIELDS}.
 */
export const EXCLUDED_DAG_FIELDS = {
  relative_fileloc: "bundle bookkeeping: where the Dag file sits in its bundle, set when packing",
};

/**
 * Eligible "dag" keys the spec cannot express, each with the shape that stops
 * it. Checked like {@link UNEXPRESSIBLE_TASK_FIELDS}.
 */
export const UNEXPRESSIBLE_DAG_FIELDS = {
  params: "an object of arbitrary shape; declared by hand in dag.ts as Params, written by serde.ts",
  timezone: "a timezone object; the schedule and the dates carry their own",
  owner_links:
    "a dict of owner names to links; declared by hand in dag.ts as OwnerLinks, written by serde.ts",
  allowed_run_types:
    "an anyOf the generator cannot narrow to one type; declared by hand in dag.ts, written by serde.ts",
  bundle_name: "an anyOf; the bundle a Dag ships in is chosen when packing",
  deadline:
    "an anyOf; deadline alerts, declared by hand in dag.ts as DeadlineAlert, written by serde-callbacks.ts",
  default_args: "a dict of arbitrary shape",
  access_control:
    "a dict of arbitrary shape; declared by hand in dag.ts as AccessControl, written by serde.ts",
  task_group: "an anyOf holding the group tree, which the Dag builds from its wiring",
  edge_info: "an object holding the edges, which the Dag builds from its wiring",
  dag_dependencies: "an object the serializer derives from the Dag's tasks",
  rerun_with_latest_version:
    "a nullable boolean the generator cannot narrow to one type; declared by hand in dag.ts, written by serde.ts",
  callback_defs: "an object of Python callback references, which the SDK writes from the callbacks",
  callback_queue: "a nullable string the SDK writes from the Dag's callback and queue settings",
  callback_executor:
    "a nullable string the SDK writes from the Dag's callback and executor settings",
};

/** Whether the serializer, not the author, owns `key` in `definition`. */
function isSerializerOwned(key, required) {
  return (
    (key.startsWith("_") && key !== "_task_display_name") ||
    required.has(key) ||
    key.startsWith("has_on_")
  );
}

/**
 * Map one schema property onto an authoring field, or return undefined when it
 * is not a scalar the spec can express (array, object, anyOf, or a `$ref`
 * other than timedelta/datetime).
 */
export function resolveField(key, prop) {
  const ref =
    typeof prop.$ref === "string" && prop.$ref.startsWith("#/definitions/")
      ? prop.$ref.slice("#/definitions/".length)
      : undefined;
  // A `"default": null` says "absent by default", which is what leaving the
  // field unset already means.
  const hasDefault = Object.hasOwn(prop, "default") && prop.default !== null;
  const base = { key, name: toCamelCase(key), ...(hasDefault && { default: prop.default }) };

  if (ref === "timedelta") return { ...base, tsType: "number", schemaType: "timedelta" };
  if (ref === "datetime") return { ...base, tsType: "Date", schemaType: "datetime" };
  if (ref !== undefined) return undefined;

  switch (prop.type) {
    case "string":
      return { ...base, tsType: "string", schemaType: "string" };
    case "integer":
    case "number":
      return { ...base, tsType: "number", schemaType: "number" };
    case "boolean":
      return { ...base, tsType: "boolean", schemaType: "boolean" };
    default:
      return undefined;
  }
}

function getDefinition(schema, name) {
  const definition = schema.definitions?.[name];
  if (!definition?.properties) {
    throw new Error(`schema has no "${name}" definition with properties`);
  }
  return definition;
}

/** Derive the `TaskSpec` fields from the "operator" definition, in schema order. */
export function selectTaskFields(schema) {
  const operator = getDefinition(schema, "operator");
  const required = new Set(operator.required ?? []);
  const matchedExclusions = new Set();
  const matchedUnexpressible = new Set();
  const matchedTypes = new Set();
  const matchedDocs = new Set();
  const fields = [];

  for (const [key, prop] of Object.entries(operator.properties)) {
    if (isSerializerOwned(key, required)) continue;
    if (Object.hasOwn(EXCLUDED_TASK_FIELDS, key)) {
      matchedExclusions.add(key);
      continue;
    }
    const field = resolveField(key, prop);
    if (field) {
      if (Object.hasOwn(TASK_FIELD_DOCS, key)) {
        matchedDocs.add(key);
        field.doc = TASK_FIELD_DOCS[key];
      }
      fields.push(field);
      continue;
    }
    if (Object.hasOwn(TASK_FIELD_TYPES, key)) {
      matchedTypes.add(key);
      fields.push({ key, name: toCamelCase(key), ...TASK_FIELD_TYPES[key] });
      continue;
    }
    // A key the spec cannot express has to be named, so a key that changes
    // shape breaks generation instead of quietly deleting its field.
    if (Object.hasOwn(UNEXPRESSIBLE_TASK_FIELDS, key)) {
      matchedUnexpressible.add(key);
      continue;
    }
    throw new Error(
      `schema property "${key}" is not a scalar TaskSpec can express; add it to ` +
        "UNEXPRESSIBLE_TASK_FIELDS with the shape that stops it, or to EXCLUDED_TASK_FIELDS",
    );
  }

  checkNoStaleEntries([
    [EXCLUDED_TASK_FIELDS, matchedExclusions, "EXCLUDED_TASK_FIELDS"],
    [UNEXPRESSIBLE_TASK_FIELDS, matchedUnexpressible, "UNEXPRESSIBLE_TASK_FIELDS"],
    [TASK_FIELD_TYPES, matchedTypes, "TASK_FIELD_TYPES"],
    [TASK_FIELD_DOCS, matchedDocs, "TASK_FIELD_DOCS"],
  ]);
  return fields;
}

/** Fail on a list entry the schema no longer has, so no list can go stale. */
function checkNoStaleEntries(lists) {
  for (const [list, matched, name] of lists) {
    for (const key of Object.keys(list)) {
      if (!matched.has(key)) {
        throw new Error(
          `${name} entry "${key}" matches no eligible schema property; remove or fix it`,
        );
      }
    }
  }
}

/** Resolve the `DAG_FIELDS` allowlist against the "dag" definition, in allowlist order. */
export function selectDagFields(schema) {
  const dag = getDefinition(schema, "dag");
  const required = new Set(dag.required ?? []);
  const fields = DAG_FIELDS.map((entry) => {
    if (entry.mapsTo !== undefined) {
      if (!Object.hasOwn(dag.properties, entry.mapsTo)) {
        throw new Error(
          `virtual Dag field "${entry.name}" lowers onto schema key "${entry.mapsTo}", which the "dag" definition no longer declares`,
        );
      }
      return {
        key: entry.mapsTo,
        name: entry.name,
        tsType: entry.tsType,
        schemaType: entry.schemaType ?? entry.tsType,
        doc: entry.doc,
        virtual: true,
      };
    }

    const prop = dag.properties[entry.key];
    if (prop === undefined) {
      throw new Error(
        `DAG_FIELDS entry "${entry.key}" is not a property of the "dag" definition; remove or fix it`,
      );
    }
    if (isSerializerOwned(entry.key, required)) {
      throw new Error(`DAG_FIELDS entry "${entry.key}" is serializer-owned and cannot be authored`);
    }

    const field = resolveField(entry.key, prop);
    if (entry.tsType) {
      return {
        ...(field ?? { key: entry.key, name: toCamelCase(entry.key) }),
        tsType: entry.tsType,
        schemaType: entry.schemaType ?? entry.tsType,
      };
    }
    if (!field) {
      throw new Error(
        `DAG_FIELDS entry "${entry.key}" is not a scalar the spec can express; give it a tsType override or remove it`,
      );
    }
    return field;
  });

  // The allowlist says which keys are authored; this says every other eligible
  // key was looked at, so a key the schema gains is a generation failure rather
  // than an option nobody notices is missing.
  const authored = new Set(DAG_FIELDS.map((entry) => entry.mapsTo ?? entry.key));
  const matchedExclusions = new Set();
  const matchedUnexpressible = new Set();
  for (const [key, prop] of Object.entries(dag.properties)) {
    if (isSerializerOwned(key, required) || authored.has(key)) continue;
    if (Object.hasOwn(EXCLUDED_DAG_FIELDS, key)) {
      matchedExclusions.add(key);
      continue;
    }
    if (!resolveField(key, prop) && Object.hasOwn(UNEXPRESSIBLE_DAG_FIELDS, key)) {
      matchedUnexpressible.add(key);
      continue;
    }
    throw new Error(
      `schema property "${key}" of the "dag" definition is in no list; add it to DAG_FIELDS to ` +
        "author it, to UNEXPRESSIBLE_DAG_FIELDS with the shape that stops it, or to EXCLUDED_DAG_FIELDS",
    );
  }
  checkNoStaleEntries([
    [EXCLUDED_DAG_FIELDS, matchedExclusions, "EXCLUDED_DAG_FIELDS"],
    [UNEXPRESSIBLE_DAG_FIELDS, matchedUnexpressible, "UNEXPRESSIBLE_DAG_FIELDS"],
  ]);
  return fields;
}

/** `max_active_tis_per_dag` -> `maxActiveTisPerDag`, `_task_display_name` -> `taskDisplayName`. */
export function toCamelCase(key) {
  return key.replace(/^_/, "").replace(/_(.)/g, (_match, char) => char.toUpperCase());
}

const LICENSE_HEADER = `/*!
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

// AUTO-GENERATED by scripts/generate-dag-schema.mjs — do not edit by hand.
// Source: schema/dag-schema.json, vendored from
// airflow-core/src/airflow/serialization/schema.json.
//
// Re-run with: pnpm run generate:dag-schema
`;

/** Render one field's doc comment: what it maps to, and its schema default. */
function renderFieldDoc(field) {
  if (field.doc) return `  /** ${field.doc} */`;
  const unit = field.schemaType === "timedelta" ? ", in seconds" : "";
  const suffix =
    field.default === undefined ? "" : ` (schema default \`${JSON.stringify(field.default)}\`)`;
  return `  /** Maps to the schema key \`${field.key}\`${unit}${suffix}. */`;
}

function renderInterface(name, doc, fields) {
  const members = fields.flatMap((field) => [
    renderFieldDoc(field),
    `  readonly ${field.name}?: ${field.tsType};`,
  ]);
  return `${doc}\nexport interface ${name} {\n${members.join("\n")}\n}\n`;
}

function renderTable(name, doc, typeName, fields) {
  const entries = fields.map((field) => {
    const parts = [
      `key: ${JSON.stringify(field.key)}`,
      `type: ${JSON.stringify(field.schemaType)}`,
    ];
    if (field.default !== undefined) parts.push(`default: ${JSON.stringify(field.default)}`);
    if (field.virtual) parts.push("virtual: true");
    return `  ${field.name}: { ${parts.join(", ")} },`;
  });
  return `${doc}\nexport const ${name} = {\n${entries.join(
    "\n",
  )}\n} as const satisfies Readonly<Record<keyof ${typeName}, SchemaField>>;\n`;
}

/** The `import type` lines for the {@link TS_TYPE_IMPORTS} names that a field's type uses. */
function renderImports(fields) {
  const used = new Set(
    fields.flatMap((field) =>
      Object.keys(TS_TYPE_IMPORTS).filter((name) => new RegExp(`\\b${name}\\b`).test(field.tsType)),
    ),
  );
  return Object.entries(TS_TYPE_IMPORTS)
    .filter(([name]) => used.has(name))
    .map(([name, path]) => `import type { ${name} } from ${JSON.stringify(path)};\n`)
    .join("");
}

export function renderModule(dagFields, taskFields) {
  const imports = renderImports([...dagFields, ...taskFields]);
  return [
    LICENSE_HEADER,
    ...(imports ? [imports] : []),
    renderInterface(
      "GeneratedDagFields",
      `/**
 * Dag-level authoring fields, from the curated allowlist in
 * scripts/generate-dag-schema.mjs resolved against the "dag" definition.
 *
 * Every field is optional: leaving one unset means the scheduler applies its
 * own default, so \`{}\` stays a valid spec and a field added here later cannot
 * break an existing call site.
 */`,
      dagFields,
    ),
    renderInterface(
      "GeneratedTaskFields",
      `/**
 * Task-level authoring fields, from the scalar properties of the "operator"
 * definition that the author rather than the serializer owns.
 *
 * Optional on the same terms as {@link GeneratedDagFields}.
 */`,
      taskFields,
    ),
    `/** How a field is carried in the serialized Dag. \`datetime\` is fractional
 *  seconds since the epoch and \`timedelta\` is seconds; both are written as
 *  numbers. \`assets\` is a list of assets, aliases and references. */
export type SchemaFieldType =
  | "string"
  | "number"
  | "boolean"
  | "string[]"
  | "datetime"
  | "timedelta"
  | "assets";

/** What the serializer needs to know about one authoring field. */
export interface SchemaField {
  /** The key this field takes in the serialized Dag. */
  readonly key: string;
  readonly type: SchemaFieldType;
  /** The schema's default, absent when it declares none. A value equal to it
   *  can be omitted, as Python's BaseSerialization omits what the scheduler
   *  re-derives. */
  readonly default?: string | number | boolean;
  /** Set when the serializer derives \`key\` from this field rather than
   *  writing the value straight through. */
  readonly virtual?: boolean;
}
`,
    renderTable(
      "DAG_SCHEMA_FIELDS",
      "/** Schema key, wire type and default of every {@link GeneratedDagFields} field. */",
      "GeneratedDagFields",
      dagFields,
    ),
    renderTable(
      "TASK_SCHEMA_FIELDS",
      "/** Schema key, wire type and default of every {@link GeneratedTaskFields} field. */",
      "GeneratedTaskFields",
      taskFields,
    ),
    `/** The \`__version\` the serializer stamps into a serialized Dag. The schema
 *  constrains it only to a positive integer, so it is pinned here and guarded
 *  by a test in airflow-core. */
export const SERIALIZATION_VERSION = ${SERIALIZATION_VERSION};
`,
  ].join("\n");
}

function main() {
  const schema = JSON.parse(readFileSync(SCHEMA_PATH, "utf8"));
  const dagFields = selectDagFields(schema);
  const taskFields = selectTaskFields(schema);

  mkdirSync(dirname(OUT_PATH), { recursive: true });
  writeFileSync(OUT_PATH, renderModule(dagFields, taskFields), "utf8");

  console.log(`wrote ${OUT_PATH}`);
  console.log(`  dag fields=${dagFields.length}, task fields=${taskFields.length}`);
}

// Importable for tests; runs only when invoked as a script.
if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  main();
}
