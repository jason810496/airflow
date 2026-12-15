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

import { existsSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";

import { ProviderSpecError, readProviderSpec, type ProviderSpecResult } from "./extract.js";
import type { TypeScript } from "./json-schema.js";
import { renderProviderSpec } from "./render.js";

const SPEC_FILENAME = "operator-spec.json";

const USAGE = `Usage: airflow-ts-provider-spec [--project <dir>] [--tsconfig <file>] [--out <path>] [--check]

Writes the operator spec of the TypeScript provider in <dir>: the Python class path, template fields
and argument schema of every defineProviderOperator<TArgs>(meta, ...) call in the sources of its
tsconfig. A Python wrapper and the other SDKs generate their operators from the spec.

Options:
  --project <dir>    Provider directory, holding package.json (default: the current directory)
  --tsconfig <file>  tsconfig of the provider's sources, relative to <dir> (default: tsconfig.json)
  --out <path>       Spec file to write (default: ${SPEC_FILENAME} in <dir>)
  --check            Write nothing, and fail when the spec file is out of date
`;

export interface ProviderSpecArgs {
  project: string;
  tsconfig: string;
  out: string | undefined;
  check: boolean;
  help: boolean;
}

function usageError(message: string): Error {
  return new Error(`${message}\n\n${USAGE}`);
}

export function parseProviderSpecArgs(argv: readonly string[]): ProviderSpecArgs {
  const args: ProviderSpecArgs = {
    project: ".",
    tsconfig: "tsconfig.json",
    out: undefined,
    check: false,
    help: false,
  };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index]!;
    if (arg === "--check") args.check = true;
    else if (arg === "--help" || arg === "-h") args.help = true;
    else if (arg === "--project" || arg === "--tsconfig" || arg === "--out") {
      const value = argv[index + 1];
      if (!value || value.startsWith("--")) throw usageError(`${arg} requires a value`);
      if (arg === "--project") args.project = value;
      else if (arg === "--tsconfig") args.tsconfig = value;
      else args.out = value;
      index += 1;
    } else {
      throw usageError(
        arg.startsWith("-") ? `Unknown option ${arg}` : `Unexpected argument ${arg}`,
      );
    }
  }
  return args;
}

async function loadTypeScript(): Promise<TypeScript> {
  try {
    const loaded = await import("typescript");
    return (loaded.default ?? loaded) as TypeScript;
  } catch (error) {
    throw new Error(
      "airflow-ts-provider-spec needs typescript; install it alongside the SDK (e.g. `npm i -D typescript`)",
      { cause: error },
    );
  }
}

function readPackage(projectDir: string): { name: string; version: string } {
  const file = path.join(projectDir, "package.json");
  if (!existsSync(file))
    throw new ProviderSpecError(
      `${file} does not exist; pass the provider directory with --project`,
    );
  const { name, version } = JSON.parse(readFileSync(file, "utf8")) as {
    name?: unknown;
    version?: unknown;
  };
  if (typeof name !== "string" || typeof version !== "string") {
    throw new ProviderSpecError(`${file} needs a "name" and a "version"`);
  }
  return { name, version };
}

export interface GenerateOptions {
  readonly projectDir: string;
  readonly tsconfig?: string;
}

export interface GeneratedSpec extends ProviderSpecResult {
  /** The text of the spec file. */
  readonly text: string;
}

/** Reads the provider in `projectDir` and renders its spec. Writes nothing. */
export async function generateProviderSpec(options: GenerateOptions): Promise<GeneratedSpec> {
  const projectDir = path.resolve(options.projectDir);
  const ts = await loadTypeScript();
  const { name, version } = readPackage(projectDir);

  const configPath = path.resolve(projectDir, options.tsconfig ?? "tsconfig.json");
  const config = ts.readConfigFile(configPath, ts.sys.readFile);
  const format = (diagnostics: readonly import("typescript").Diagnostic[]) =>
    ts.formatDiagnostics(diagnostics, {
      getCanonicalFileName: (file) => file,
      getCurrentDirectory: () => projectDir,
      getNewLine: () => "\n",
    });
  if (config.error) throw new ProviderSpecError(format([config.error]).trim());
  const parsed = ts.parseJsonConfigFileContent(config.config, ts.sys, path.dirname(configPath));
  if (parsed.errors.length > 0) throw new ProviderSpecError(format(parsed.errors).trim());

  const program = ts.createProgram({ rootNames: parsed.fileNames, options: parsed.options });
  const result = readProviderSpec({ ts, program, projectDir, packageName: name, version });
  return { ...result, text: renderProviderSpec(result.spec) };
}

/** Writes the spec, or with `--check` fails when the spec file differs. */
export async function runProviderSpec(argv: readonly string[]): Promise<void> {
  const args = parseProviderSpecArgs(argv);
  if (args.help) {
    console.log(USAGE);
    return;
  }
  const projectDir = path.resolve(args.project);
  const out = path.resolve(projectDir, args.out ?? SPEC_FILENAME);
  const { text, spec, notes } = await generateProviderSpec({ projectDir, tsconfig: args.tsconfig });
  for (const note of notes) console.warn(note);

  const current = existsSync(out) ? readFileSync(out, "utf8") : undefined;
  if (args.check) {
    if (current !== text) {
      throw new ProviderSpecError(
        `${out} is out of date; run airflow-ts-provider-spec${args.project === "." ? "" : ` --project ${args.project}`}`,
      );
    }
    console.log(`${out} is up to date`);
    return;
  }
  if (current !== text) writeFileSync(out, text, "utf8");
  console.log(
    `${current === text ? "Unchanged" : "Wrote"} ${out} (${Object.keys(spec.operators).length} operators)`,
  );
}
