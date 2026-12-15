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

// Generates one npm package per Python provider under `providers/python/`, from the operator
// specs that `scripts/ci/lang_sdk_providers/generate_operator_specs.py` writes to
// `providers/<provider>/operator-spec.json` at the repository root (core ADR-0025).
//
// Each Python operator module becomes one TypeScript module of the same path. It holds a
// `defineProviderOperator` binding without a class per operator, so a Python worker builds and runs
// the task. `tests/scripts/generate-providers.test.ts` fails when the committed packages differ from
// what this script writes.
//
// Re-run with: pnpm run generate:providers (pnpm run check:providers only reports the drift)

import console from "node:console";
import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join, relative, resolve, sep } from "node:path";
import process from "node:process";
import { fileURLToPath, pathToFileURL } from "node:url";

import { format, resolveConfig } from "prettier";

const HERE = dirname(fileURLToPath(import.meta.url));
export const TS_SDK_ROOT = resolve(HERE, "..");
export const REPO_ROOT = resolve(TS_SDK_ROOT, "..");
export const PROVIDER_SOURCES_DIR = join(REPO_ROOT, "providers");
export const PROVIDERS_DIR = join(TS_SDK_ROOT, "providers", "python");
const SPEC_FILE_NAME = "operator-spec.json";
const SPEC_SCRIPT = "scripts/ci/lang_sdk_providers/generate_operator_specs.py";
const SUPPORTED_SPEC_MAJOR = "1";
const PYTHON_PACKAGE_PREFIX = "apache-airflow-providers-";

/** The spec has something a TypeScript binding cannot express. */
export class UnsupportedSpecError extends Error {}

const LICENSE_LINES = [
  "Licensed to the Apache Software Foundation (ASF) under one",
  "or more contributor license agreements.  See the NOTICE file",
  "distributed with this work for additional information",
  "regarding copyright ownership.  The ASF licenses this file",
  "to you under the Apache License, Version 2.0 (the",
  '"License"); you may not use this file except in compliance',
  "with the License.  You may obtain a copy of the License at",
  "",
  "  http://www.apache.org/licenses/LICENSE-2.0",
  "",
  "Unless required by applicable law or agreed to in writing,",
  "software distributed under the License is distributed on an",
  '"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY',
  "KIND, either express or implied.  See the License for the",
  "specific language governing permissions and limitations",
  "under the License.",
];

const TS_LICENSE = [
  "/*!",
  ...LICENSE_LINES.map((line) => (line ? ` * ${line}` : " *")),
  " */",
  "",
].join("\n");

const MD_LICENSE = [
  "<!--",
  ...LICENSE_LINES.map((line) => (line ? ` ${line}` : "")),
  " -->",
  "",
].join("\n");

/** `bucket_name` -> `bucketName`. Underscores at the start or the end of a name stay. */
export function toCamelCase(name) {
  return name.replace(/(?<=[a-zA-Z0-9])_+([a-zA-Z0-9])/g, (_, letter) => letter.toUpperCase());
}

/**
 * The provider a spec describes. The package `apache-airflow-providers-common-ai` is the Python
 * provider `common.ai`, in the directory `common-ai`.
 */
export function readProvider(spec) {
  const [major] = String(spec.spec_version).split(".");
  if (major !== SUPPORTED_SPEC_MAJOR) {
    throw new UnsupportedSpecError(
      `The operator spec of ${spec.package} has version ${spec.spec_version}; this generator ` +
        `reads version ${SUPPORTED_SPEC_MAJOR}.x`,
    );
  }
  if (!spec.package.startsWith(PYTHON_PACKAGE_PREFIX)) {
    throw new UnsupportedSpecError(
      `The package "${spec.package}" of an operator spec does not start with ${PYTHON_PACKAGE_PREFIX}`,
    );
  }
  const slug = spec.package.slice(PYTHON_PACKAGE_PREFIX.length);
  return {
    slug,
    id: slug.replaceAll("-", "."),
    pythonPackage: spec.package,
    version: spec.version,
    npmName: `@apache-airflow/providers-python-${slug}`,
  };
}

/**
 * The Python module and class of an operator, and the path of the module inside the provider:
 * `airflow.providers.amazon.aws.operators.s3.S3ListOperator` is `aws/operators/s3`.
 */
export function splitClassPath(classPath, provider) {
  const split = classPath.lastIndexOf(".");
  const module = classPath.slice(0, split);
  const prefix = `airflow.providers.${provider.id}.`;
  if (!module.startsWith(prefix)) {
    throw new UnsupportedSpecError(`${classPath} is not in a module of provider ${provider.id}`);
  }
  return {
    module,
    className: classPath.slice(split + 1),
    path: module.slice(prefix.length).replaceAll(".", "/"),
  };
}

const PRIMITIVES = {
  string: "string",
  integer: "number",
  number: "number",
  boolean: "boolean",
  null: "null",
};

function unionOf(members) {
  return [...new Set(members)].join(" | ");
}

function isIdentifier(name) {
  return /^[A-Za-z_$][\w$]*$/.test(name);
}

// What a top-level format changes: a string becomes a `Date`, a number stays a number of seconds.
const FORMAT_TYPES = { "date-time": "string", "duration-seconds": "number" };

/**
 * The format of an argument that JSON has no type for, from the top of its schema: `date-time`
 * (a `Date`) or `duration-seconds` (a number of seconds for a Python `timedelta`).
 */
export function getFormat(schema, where) {
  if (schema.format === undefined) return undefined;
  const expected = FORMAT_TYPES[schema.format];
  if (expected === undefined) {
    throw new UnsupportedSpecError(`${where}: the format "${schema.format}" is not supported`);
  }
  const types = Array.isArray(schema.type) ? schema.type : [schema.type];
  if (
    schema.anyOf !== undefined ||
    schema.enum !== undefined ||
    !types.some((type) => type === expected || (expected === "number" && type === "integer"))
  ) {
    throw new UnsupportedSpecError(
      `${where}: the format "${schema.format}" needs a ${expected} type, not ${JSON.stringify(schema.type ?? null)}`,
    );
  }
  return schema.format;
}

/** The TypeScript type of a JSON Schema. `uses` collects the SDK types the result names. */
export function renderType(schema, where, uses, top = false) {
  if (schema.format !== undefined && !top) {
    throw new UnsupportedSpecError(
      `${where}: the format "${schema.format}" is only supported at the top of an argument`,
    );
  }
  if (schema.anyOf !== undefined) {
    return unionOf(schema.anyOf.map((member) => renderType(member, where, uses)));
  }
  if (schema.enum !== undefined) {
    return unionOf(schema.enum.map((member) => JSON.stringify(member)));
  }
  const { type } = schema;
  const renderJsonValue = () => {
    uses.add("JsonValue");
    return "JsonValue";
  };
  if (type === undefined) return renderJsonValue();
  if (Array.isArray(type)) {
    return unionOf(type.map((name) => renderType({ ...schema, type: name }, where, uses, top)));
  }
  if (type === "string" && schema.format === "date-time") return "Date";
  if (type in PRIMITIVES) return PRIMITIVES[type];
  if (type === "array") {
    if (schema.prefixItems !== undefined) {
      const members = schema.prefixItems.map((item) => renderType(item, where, uses));
      return `readonly [${members.join(", ")}]`;
    }
    const item =
      schema.items === undefined ? renderJsonValue() : renderType(schema.items, where, uses);
    return `readonly (${item})[]`;
  }
  if (type === "object") {
    const { properties, additionalProperties } = schema;
    if (properties !== undefined && additionalProperties !== undefined) {
      throw new UnsupportedSpecError(
        `${where}: an object with both properties and additionalProperties is not supported`,
      );
    }
    if (properties !== undefined) {
      const required = new Set(schema.required ?? []);
      const fields = Object.entries(properties).map(
        ([name, property]) =>
          `readonly ${isIdentifier(name) ? name : JSON.stringify(name)}${required.has(name) ? "" : "?"}: ` +
          renderType(property, `${where}.${name}`, uses),
      );
      return `{ ${fields.join("; ")} }`;
    }
    const value =
      additionalProperties === undefined
        ? renderJsonValue()
        : renderType(additionalProperties, where, uses);
    return `Readonly<Record<string, ${value}>>`;
  }
  throw new UnsupportedSpecError(`${where}: the type "${type}" is not supported`);
}

/** The TypeScript name of each Python argument. A name another argument already has gets a `_`. */
export function nameArguments(pythonNames, where) {
  const names = new Map();
  const taken = new Set();
  for (const pythonName of pythonNames) {
    let name = toCamelCase(pythonName);
    // `{ __proto__: ... }` sets a prototype instead of a key.
    if (name === "__proto__") name += "_";
    while (taken.has(name)) name += "_";
    taken.add(name);
    names.set(pythonName, name);
  }
  if (names.size !== new Set(pythonNames).size) {
    throw new UnsupportedSpecError(`${where}: an argument name is listed twice`);
  }
  return names;
}

function renderDefaultDoc(schema) {
  if (schema.default === undefined) return "";
  const value = JSON.stringify(schema.default);
  if (value.length > 60 || value.includes("*/")) return "";
  return `  /** Defaults to \`${value}\`. */\n`;
}

function renderOperator(classPath, operator, provider, uses) {
  const { module, className } = splitClassPath(classPath, provider);
  const { properties } = operator.args;
  const required = new Set(operator.args.required ?? []);
  const pythonNames = Object.keys(properties);
  const names = nameArguments(pythonNames, classPath);
  const argsName = `${className}Args`;

  const fields = pythonNames.map((pythonName) => {
    const schema = properties[pythonName];
    const where = `${classPath}.${pythonName}`;
    getFormat(schema, where);
    const type = renderType(schema, where, uses, true);
    return (
      renderDefaultDoc(schema) +
      `  readonly ${names.get(pythonName)}${required.has(pythonName) ? "" : "?"}: ${type};\n`
    );
  });
  const params = pythonNames.map((pythonName) => {
    const argFormat = getFormat(properties[pythonName], `${classPath}.${pythonName}`);
    const entries = [
      `name: ${JSON.stringify(pythonName)}`,
      ...(required.has(pythonName) ? ["required: true"] : []),
      ...(argFormat === undefined ? [] : [`format: ${JSON.stringify(argFormat)}`]),
    ];
    return `    ${names.get(pythonName)}: { ${entries.join(", ")} },\n`;
  });
  // A template field that is not an argument has nothing for Python to render.
  const templateFields = operator.template_fields.filter((field) => pythonNames.includes(field));
  const definition = [
    `  module: ${JSON.stringify(module)},`,
    `  className: ${JSON.stringify(className)},`,
    `  params: {\n${params.join("")}  },`,
    `  templateFields: ${JSON.stringify(templateFields)},`,
    operator.is_sensor && "  isSensor: true,",
    operator.can_skip_downstream && "  canSkipDownstream: true,",
    operator.ui_color && `  uiColor: ${JSON.stringify(operator.ui_color)},`,
    operator.ui_fgcolor && `  uiFgcolor: ${JSON.stringify(operator.ui_fgcolor)},`,
  ].filter(Boolean);

  const argsType =
    fields.length === 0
      ? `export type ${argsName} = Record<never, never>;\n`
      : `export interface ${argsName} {\n${fields.join("")}}\n`;
  return (
    argsType +
    `\n/**\n * \`${className}\` of \`${provider.pythonPackage}\`. A Python worker runs the task.\n */\n` +
    `export const ${className} = defineProviderOperator<${argsName}>({\n${definition.join("\n")}\n});\n`
  );
}

let prettierOptions;

async function formatTypeScript(source) {
  prettierOptions ??= (await resolveConfig(join(TS_SDK_ROOT, "generated.ts"))) ?? {};
  return format(source, { ...prettierOptions, parser: "typescript" });
}

/** The TypeScript module that holds the operators of one Python module. */
export async function renderModule(moduleName, operators, provider) {
  const uses = new Set();
  const body = operators
    .map(([classPath, operator]) => renderOperator(classPath, operator, provider, uses))
    .join("\n");
  const imports = ["defineProviderOperator", ...(uses.has("JsonValue") ? ["type JsonValue"] : [])];
  return formatTypeScript(
    [
      TS_LICENSE,
      "// Generated by ts-sdk/scripts/generate-providers.mjs. Do not edit by hand.",
      `// Source: ${moduleName} of ${provider.pythonPackage} ${provider.version}.`,
      "",
      `import { ${imports.join(", ")} } from "@apache-airflow/ts-sdk";`,
      "",
      body,
    ].join("\n"),
  );
}

function toJson(value) {
  return `${JSON.stringify(value, null, 2)}\n`;
}

function renderPackageJson(provider, sdkPackage) {
  return toJson({
    name: provider.npmName,
    version: provider.version,
    description: `Bindings for the operators and sensors of ${provider.pythonPackage}, for Apache Airflow Dags written with the TypeScript SDK`,
    license: "Apache-2.0",
    author: "Apache Software Foundation",
    type: "module",
    homepage: "https://airflow.apache.org",
    repository: {
      type: "git",
      url: "https://github.com/apache/airflow.git",
      directory: `ts-sdk/providers/python/${provider.slug}`,
    },
    bugs: { url: "https://github.com/apache/airflow/issues" },
    publishConfig: { access: "public" },
    exports: { "./*": { types: "./dist/*.d.ts", default: "./dist/*.js" } },
    files: ["dist", "README.md", "LICENSE", "NOTICE"],
    scripts: {
      clean: "node -e \"require('node:fs').rmSync('dist', { recursive: true, force: true })\"",
      build: "pnpm run clean && tsc -p tsconfig.build.json",
      prepack: "pnpm run build",
    },
    keywords: ["airflow", "apache-airflow", "typescript", "aip-108", provider.id],
    engines: sdkPackage.engines,
    peerDependencies: { [sdkPackage.name]: `^${sdkPackage.version}` },
    devDependencies: {
      [sdkPackage.name]: "workspace:*",
      "@types/node": sdkPackage.devDependencies["@types/node"],
      typescript: sdkPackage.devDependencies.typescript,
    },
  });
}

// The package refers to the SDK by name, so it resolves the built `../../../dist` like a consumer.
const TSCONFIG_BUILD = toJson({
  extends: "../../../tsconfig.json",
  compilerOptions: {
    noEmit: false,
    outDir: "./dist",
    rootDir: "./src",
    sourceMap: false,
    declarationMap: false,
    paths: {},
  },
  include: ["src/**/*.ts"],
});

function renderReadme(provider, modules) {
  const firstOperators = modules[0][1];
  const example = splitClassPath(firstOperators[0][0], provider);
  const rows = modules.flatMap(([, operators]) =>
    operators.map(([classPath]) => {
      const { className, path } = splitClassPath(classPath, provider);
      return `| \`${className}\` | \`${provider.npmName}/${path}\` |`;
    }),
  );
  return [
    MD_LICENSE,
    `# ${provider.npmName}`,
    "",
    `The operators and sensors of \`${provider.pythonPackage}\` ${provider.version}, for a Dag written with`,
    "[`@apache-airflow/ts-sdk`](https://www.npmjs.com/package/@apache-airflow/ts-sdk).",
    "",
    "A binding has no task body. It records the Python operator and its arguments in the Dag.",
    `A Python worker that has \`${provider.pythonPackage}\` installed runs the operator.`,
    "Such a task takes `[operators] default_queue`, not the Dag's queue. Set `queue` in its task",
    "options when no Python worker serves that queue.",
    "",
    "```ts",
    'import { Dag } from "@apache-airflow/ts-sdk";',
    `import { ${example.className} } from "${provider.npmName}/${example.path}";`,
    "",
    'const dag = new Dag("example");',
    `dag.task("my_task", ${example.className}({ /* ... */ }))();`,
    "```",
    "",
    "A module mirrors the Python module of the same path, and an argument is the Python argument in",
    "camel case. A template field takes a Jinja template, or the result of another task. A `datetime`",
    "is a `Date`, and a `timedelta` is a number of seconds.",
    "",
    "This package is generated. To change it, regenerate the operator spec and then the package:",
    "",
    "```bash",
    `python3 ${SPEC_SCRIPT} --allow-list ${provider.id}`,
    "pnpm --dir ts-sdk run generate:providers",
    "```",
    "",
    "## Operators",
    "",
    "| Operator | Module |",
    "| --- | --- |",
    ...rows,
    "",
  ].join("\n");
}

/** Every file of one provider package, keyed by its path inside the package. */
export async function renderPackage(spec, sdkPackage, ownDocs) {
  const provider = readProvider(spec);
  const byModule = new Map();
  for (const entry of Object.entries(spec.operators).sort(([a], [b]) => (a < b ? -1 : 1))) {
    const { module } = splitClassPath(entry[0], provider);
    if (!byModule.has(module)) byModule.set(module, []);
    byModule.get(module).push(entry);
  }
  const modules = [...byModule].sort(([a], [b]) => (a < b ? -1 : 1));
  if (modules.length === 0) {
    throw new UnsupportedSpecError(`The operator spec of ${spec.package} has no operators`);
  }
  const files = new Map([
    ["package.json", renderPackageJson(provider, sdkPackage)],
    ["tsconfig.build.json", TSCONFIG_BUILD],
    ["README.md", renderReadme(provider, modules)],
    ["LICENSE", ownDocs.license],
    ["NOTICE", ownDocs.notice],
  ]);
  for (const [moduleName, operators] of modules) {
    const { path } = splitClassPath(operators[0][0], provider);
    files.set(`src/${path}.ts`, await renderModule(moduleName, operators, provider));
  }
  return { provider, files };
}

function listFiles(directory) {
  if (!existsSync(directory)) return [];
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    if (entry.name === "node_modules" || entry.name === "dist") return [];
    const path = join(directory, entry.name);
    return entry.isDirectory() ? listFiles(path) : [path];
  });
}

/**
 * The operator spec of every provider under `providerSourcesDir`. A provider is a directory with a
 * `provider.yaml`, such as `amazon/` or `common/ai/`.
 */
export function findSpecFiles(providerSourcesDir) {
  if (existsSync(join(providerSourcesDir, "provider.yaml"))) {
    const specFile = join(providerSourcesDir, SPEC_FILE_NAME);
    return existsSync(specFile) ? [specFile] : [];
  }
  if (!existsSync(providerSourcesDir)) return [];
  return readdirSync(providerSourcesDir, { withFileTypes: true })
    .filter((entry) => entry.isDirectory() && !entry.name.startsWith("."))
    .flatMap((entry) => findSpecFiles(join(providerSourcesDir, entry.name)))
    .sort();
}

/** The `ts-sdk/package.json`, whose name, version and engines the provider packages follow. */
export function readSdkPackage() {
  return JSON.parse(readFileSync(join(TS_SDK_ROOT, "package.json"), "utf8"));
}

/**
 * Write the package of every spec in `specFiles` to `providersDir`, and remove what no spec
 * produces. With `check`, write nothing and only return the paths that would change.
 */
export async function generate({ specFiles, providersDir, sdkPackage, check = false }) {
  const ownDocs = {
    license: readFileSync(join(TS_SDK_ROOT, "LICENSE"), "utf8"),
    notice: readFileSync(join(TS_SDK_ROOT, "NOTICE"), "utf8"),
  };
  const changed = [];
  const expected = new Set();
  for (const specFile of specFiles) {
    const spec = JSON.parse(readFileSync(specFile, "utf8"));
    const { provider, files } = await renderPackage(spec, sdkPackage, ownDocs);
    for (const [path, content] of files) {
      const target = join(providersDir, provider.slug, ...path.split("/"));
      expected.add(target);
      const current = existsSync(target) ? readFileSync(target, "utf8") : undefined;
      if (current === content) continue;
      changed.push(target);
      if (!check) {
        mkdirSync(dirname(target), { recursive: true });
        writeFileSync(target, content, "utf8");
      }
    }
  }
  // A module whose operators all left the spec, or a provider that left the allow list.
  for (const stale of listFiles(providersDir).filter((path) => !expected.has(path))) {
    changed.push(stale);
    if (!check) rmSync(stale);
  }
  return changed;
}

async function main() {
  const check = process.argv.includes("--check");
  const specFiles = findSpecFiles(PROVIDER_SOURCES_DIR);
  if (specFiles.length === 0) {
    throw new Error(`No ${SPEC_FILE_NAME} under ${PROVIDER_SOURCES_DIR}; run ${SPEC_SCRIPT} first`);
  }
  const changed = await generate({
    specFiles,
    providersDir: PROVIDERS_DIR,
    sdkPackage: readSdkPackage(),
    check,
  });
  for (const path of changed) console.log(relative(TS_SDK_ROOT, path).split(sep).join("/"));
  if (check && changed.length > 0) {
    console.error(
      `${changed.length} files under providers/python are out of date. Run: pnpm run generate:providers`,
    );
    process.exitCode = 1;
  } else {
    console.log(check ? "providers/python is up to date" : `wrote ${changed.length} files`);
  }
}

// Importable for tests; runs only when invoked as a script.
if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  await main();
}
