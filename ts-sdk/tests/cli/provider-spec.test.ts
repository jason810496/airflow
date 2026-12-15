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

import { spawnSync } from "node:child_process";
import {
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
  utimesSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, it, vi } from "vitest";

import { ProviderSpecError, type ProviderSpec } from "../../src/cli/provider-spec/extract.js";
import {
  generateProviderSpec,
  parseProviderSpecArgs,
  runProviderSpec,
} from "../../src/cli/provider-spec/run.js";

const FIXTURES = fileURLToPath(new URL("fixtures/provider-spec/", import.meta.url));
const SDK_STUB = join(FIXTURES, "sdk-stub.d.ts");
const SDK_SOURCE = fileURLToPath(new URL("../../src/index.ts", import.meta.url));
const TS_SDK_DIR = fileURLToPath(new URL("../..", import.meta.url));
const REPO_ROOT = join(TS_SDK_DIR, "..");

const SPEC_MAIN = join(TS_SDK_DIR, "src/cli/provider-spec/main.ts");
const OPERATOR = "airflow.providers.ts.demo.operators.demo.DemoOperator";
const SLOW_MS = 60_000;

const directories: string[] = [];

afterEach(() => {
  vi.restoreAllMocks();
  for (const directory of directories.splice(0))
    rmSync(directory, { recursive: true, force: true });
});

function makeDirectory(): string {
  const directory = mkdtempSync(join(tmpdir(), "airflow-ts-provider-spec-"));
  directories.push(directory);
  return directory;
}

/** A provider project whose `@apache-airflow/ts-sdk` is `sdk`, with `sources` under `src/`. */
function makeProject(sources: Record<string, string>, sdk = SDK_STUB): string {
  const project = makeDirectory();
  writeFileSync(
    join(project, "package.json"),
    JSON.stringify({ name: "@acme/providers-demo", version: "1.2.3" }),
  );
  writeFileSync(
    join(project, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        target: "es2023",
        module: "NodeNext",
        moduleResolution: "NodeNext",
        strict: true,
        lib: ["es2023"],
        types: [],
        noEmit: true,
        paths: { "@apache-airflow/ts-sdk": [sdk] },
      },
      include: ["src/**/*.ts"],
    }),
  );
  for (const [file, text] of Object.entries(sources)) {
    mkdirSync(dirname(join(project, "src", file)), { recursive: true });
    writeFileSync(join(project, "src", file), text);
  }
  return project;
}

const IMPORT = 'import { defineProviderOperator, type JsonValue } from "@apache-airflow/ts-sdk";';

/**
 * One operator whose arguments are `args` (a key ending in `?` is optional), each named in Python as
 * it is in TypeScript. `formats` and `defaults` are written to `params` and to a JSDoc tag.
 */
function operatorSource(
  args: Record<string, string>,
  { formats = {}, defaults = {}, meta = "" } = {} as {
    formats?: Record<string, string>;
    defaults?: Record<string, string>;
    meta?: string;
  },
): string {
  const entries = Object.entries(args).map(([raw, type]) => {
    const optional = raw.endsWith("?");
    return { key: optional ? raw.slice(0, -1) : raw, optional, type };
  });
  const fields = entries.map(({ key, optional, type }) => {
    const doc = defaults[key] === undefined ? "" : `/** @default ${defaults[key]} */ `;
    return `  ${doc}readonly ${key}${optional ? "?" : ""}: ${type};`;
  });
  const params = entries.map(({ key, optional, ...rest }) => {
    void rest;
    const format = formats[key] === undefined ? "" : `, format: "${formats[key]}"`;
    return `    ${key}: { name: "${key}"${optional ? "" : ", required: true"}${format} },`;
  });
  return [
    IMPORT,
    "export interface DemoArgs {",
    ...fields,
    "}",
    "export const DemoOperator = defineProviderOperator<DemoArgs>({",
    '  module: "airflow.providers.ts.demo.operators.demo",',
    '  className: "DemoOperator",',
    "  params: {",
    ...params,
    "  },",
    meta,
    "});",
    "",
  ].join("\n");
}

async function read(project: string): Promise<ProviderSpec> {
  return (await generateProviderSpec({ projectDir: project })).spec;
}

async function readArgs(
  args: Record<string, string>,
  options?: Parameters<typeof operatorSource>[1],
) {
  const project = makeProject({ "demo.ts": operatorSource(args, options) });
  const { spec, notes } = await generateProviderSpec({ projectDir: project });
  return { args: spec.operators[OPERATOR]!.args, notes };
}

describe("argument types", () => {
  it("maps each TypeScript type to the JSON Schema a spec holds", async () => {
    const { args, notes } = await readArgs(
      {
        str: "string",
        num: "number",
        flag: "boolean",
        maybe: "string | null",
        undef: "string | undefined",
        "optNull?": "number | null",
        mode: '"slow" | "fast"',
        modeOrNull: '"b" | "a" | null',
        yes: "true",
        level: "2 | 1",
        wide: "0.5 | 1",
        list: "string[]",
        readonlyList: "readonly string[]",
        generic: "ReadonlyArray<number>",
        anyList: "unknown[]",
        pair: "readonly [string, number]",
        bag: "Record<string, unknown>",
        json: "Readonly<Record<string, JsonValue>>",
        strings: "Record<string, string>",
        nested: "{ readonly id: string; readonly tag?: string }",
        anything: "unknown",
        jsonValue: "JsonValue",
        "optJson?": "JsonValue",
        mixed: "string | number",
        either: "string | readonly string[]",
        eitherOrNull: "string | readonly string[] | null",
        skipsFunction: "string | (() => void)",
        when: "Date",
        "maybeWhen?": "Date | null",
        secs: "number",
        "maybeSecs?": "number | null",
      },
      {
        formats: {
          when: "date-time",
          maybeWhen: "date-time",
          secs: "duration-seconds",
          maybeSecs: "duration-seconds",
        },
      },
    );
    expect(notes).toEqual([]);
    expect(args.properties).toEqual({
      str: { type: "string" },
      num: { type: "number" },
      flag: { type: "boolean" },
      maybe: { type: ["string", "null"] },
      undef: { type: "string" },
      optNull: { type: ["number", "null"] },
      mode: { type: "string", enum: ["fast", "slow"] },
      modeOrNull: { type: ["string", "null"], enum: ["a", "b", null] },
      yes: { type: "boolean", enum: [true] },
      level: { type: "number", enum: [1, 2] },
      wide: { type: "number" },
      list: { type: "array", items: { type: "string" } },
      readonlyList: { type: "array", items: { type: "string" } },
      generic: { type: "array", items: { type: "number" } },
      anyList: { type: "array" },
      pair: {
        type: "array",
        prefixItems: [{ type: "string" }, { type: "number" }],
        minItems: 2,
        maxItems: 2,
      },
      bag: { type: "object" },
      json: { type: "object" },
      strings: { type: "object", additionalProperties: { type: "string" } },
      nested: {
        type: "object",
        properties: { id: { type: "string" }, tag: { type: "string" } },
        required: ["id"],
      },
      anything: {},
      jsonValue: {},
      optJson: {},
      mixed: { type: ["number", "string"] },
      either: { anyOf: [{ type: "array", items: { type: "string" } }, { type: "string" }] },
      eitherOrNull: {
        anyOf: [{ type: "array", items: { type: "string" } }, { type: "string" }, { type: "null" }],
      },
      skipsFunction: { type: "string" },
      when: { type: "string", format: "date-time" },
      maybeWhen: { type: ["string", "null"], format: "date-time" },
      secs: { type: "number", format: "duration-seconds" },
      maybeSecs: { type: ["number", "null"], format: "duration-seconds" },
    });
    expect(args.required).toEqual([
      "str",
      "num",
      "flag",
      "maybe",
      "undef",
      "mode",
      "modeOrNull",
      "yes",
      "level",
      "wide",
      "list",
      "readonlyList",
      "generic",
      "anyList",
      "pair",
      "bag",
      "json",
      "strings",
      "nested",
      "anything",
      "jsonValue",
      "mixed",
      "either",
      "eitherOrNull",
      "skipsFunction",
      "when",
      "secs",
    ]);
  });

  it("keeps the arguments in the order of params, and leaves out an empty required list", async () => {
    const { args } = await readArgs({ "z?": "string", "a?": "number" });
    expect(Object.keys(args.properties)).toEqual(["z", "a"]);
    expect(args).not.toHaveProperty("required");
  });

  it("reads a JSDoc @default into the schema of an optional argument", async () => {
    const { args } = await readArgs(
      {
        "connId?": "string",
        "retries?": "number",
        "flags?": "readonly string[]",
        "dry?": "boolean",
      },
      { defaults: { connId: '"aws_default"', retries: "`3`", flags: '["a", "b"]', dry: "false" } },
    );
    expect(args.properties).toEqual({
      connId: { type: "string", default: "aws_default" },
      retries: { type: "number", default: 3 },
      flags: { type: "array", items: { type: "string" }, default: ["a", "b"] },
      dry: { type: "boolean", default: false },
    });
  });

  it("leaves out an optional argument that JSON cannot carry and says so", async () => {
    const { args, notes } = await readArgs({ keep: "string", "callback?": "() => void" });
    expect(Object.keys(args.properties)).toEqual(["keep"]);
    expect(notes).toEqual([
      expect.stringMatching(
        /src\/demo\.ts:4:\d+: argument "callback" of .*DemoOperator is left out of the spec: a function/,
      ),
    ]);
  });

  it("describes an operator with no arguments", async () => {
    const project = makeProject({
      "demo.ts": `${IMPORT}
export const PingOperator = defineProviderOperator<void>({
  module: "airflow.providers.ts.demo.operators.ping",
  className: "PingOperator",
  params: {},
});`,
    });
    const { operators } = await read(project);
    expect(operators["airflow.providers.ts.demo.operators.ping.PingOperator"]!.args).toEqual({
      type: "object",
      properties: {},
    });
  });
});

describe("argument errors", () => {
  const fails = async (
    args: Record<string, string>,
    message: RegExp,
    options?: Parameters<typeof operatorSource>[1],
  ) => {
    const project = makeProject({ "demo.ts": operatorSource(args, options) });
    await expect(generateProviderSpec({ projectDir: project })).rejects.toThrow(message);
  };

  it("names the file, the line and the argument when a required type has no JSON form", async () => {
    await fails(
      { ok: "string", callback: "() => void" },
      /^src\/demo\.ts:4:\d+: argument "callback" of airflow\.providers\.ts\.demo\.operators\.demo\.DemoOperator has type `\(\) => void`, which JSON cannot carry: a function$/,
    );
  });

  it.each([
    ["a class instance", "Map<string, string>", /not a plain object/],
    ["a bigint", "bigint", /`bigint` has no JSON form/],
    ["a symbol", "symbol", /has no JSON form/],
    ["a Date inside an array", "readonly Date[]", /only supported as a whole argument/],
    ["a Date next to a string", "Date | string", /a Date next to a string/],
    ["a tuple with an optional member", "[string, number?]", /optional or rest element/],
    ["an object with a method", "{ run(): void }", /property "run" is a function/],
  ])("rejects %s", async (_, type, message) => {
    await fails({ value: type }, message);
  });

  it("asks for format date-time on a Date", async () => {
    await fails(
      { when: "Date" },
      /argument "when".*is a Date, so `params\.when` needs `format: "date-time"`/,
    );
  });

  it("rejects a date-time format without a Date, and a duration format without a number", async () => {
    await fails({ text: "string" }, /argument "text".*has `format: "date-time"` but no Date type/, {
      formats: { text: "date-time" },
    });
    await fails(
      { text: "string" },
      /argument "text".*`format: "duration-seconds"`, which needs a number type/,
      { formats: { text: "duration-seconds" } },
    );
  });

  it("rejects a @default on a required argument and a default that is not JSON", async () => {
    await fails({ name: "string" }, /argument "name".* is required, so it has no @default/, {
      defaults: { name: '"x"' },
    });
    await fails({ "name?": "string" }, /@default must be a JSON string, number, boolean or array/, {
      defaults: { name: "oops" },
    });
  });

  it("checks the required flag of params against the optional mark of the type", async () => {
    const source = operatorSource({ "name?": "string" }).replace(
      'name: { name: "name" }',
      'name: { name: "name", required: true }',
    );
    await expect(
      generateProviderSpec({ projectDir: makeProject({ "demo.ts": source }) }),
    ).rejects.toThrow(/argument "name".* is required in `params` but optional in its type/);
    const reverse = operatorSource({ name: "string" }).replace(", required: true", "");
    await expect(
      generateProviderSpec({ projectDir: makeProject({ "demo.ts": reverse }) }),
    ).rejects.toThrow(/argument "name".* is optional in `params` but required in its type/);
  });
});

describe("meta errors", () => {
  const failsWith = async (source: string, message: RegExp) => {
    const project = makeProject({ "demo.ts": source });
    await expect(generateProviderSpec({ projectDir: project })).rejects.toThrow(message);
  };
  const call = (typeArgument: string, meta: string) =>
    `${IMPORT}\nexport interface DemoArgs { readonly a?: string }\n` +
    `export const DemoOperator = defineProviderOperator${typeArgument}(${meta});\n`;
  const META = 'module: "airflow.providers.ts.demo.operators.demo", className: "DemoOperator"';

  it("needs the arguments type as a type argument", async () => {
    await failsWith(
      call("", `{ ${META}, params: { a: { name: "a" } } }`),
      /needs its arguments type as a type argument/,
    );
  });

  it("needs a params entry for each property, and a property for each params entry", async () => {
    await failsWith(
      call("<DemoArgs>", `{ ${META}, params: {} }`),
      /argument "a" of .*DemoOperator is not in `params`/,
    );
    await failsWith(
      call("<DemoArgs>", `{ ${META}, params: { a: { name: "a" }, b: { name: "b" } } }`),
      /`params` of .*DemoOperator has "b", which its arguments type does not have/,
    );
  });

  it("reads meta from an object literal only", async () => {
    await failsWith(
      `${IMPORT}\nconst meta = { ${META}, params: {} };\n` +
        "export const DemoOperator = defineProviderOperator<void>(meta);\n",
      /the meta argument must be an object literal/,
    );
    await failsWith(
      call("<DemoArgs>", `{ ...base, ${META}, params: { a: { name: "a" } } }`).replace(
        IMPORT,
        `${IMPORT}\ndeclare const base: object;`,
      ),
      /plain `name: value` members/,
    );
  });

  it("needs a string literal module and className", async () => {
    await failsWith(
      call("<DemoArgs>", `{ module: 1, className: "X", params: { a: { name: "a" } } }`),
      /`module` must be a string literal/,
    );
    await failsWith(
      call("<DemoArgs>", `{ module: "m", params: { a: { name: "a" } } }`),
      /the meta argument needs `className`/,
    );
  });

  it("rejects a repeated Python name, an unknown format and a template field that is no argument", async () => {
    await failsWith(
      call("<DemoArgs>", `{ ${META}, params: { a: { name: "x" }, b: { name: "x" } } }`),
      /two arguments of DemoOperator are named "x"/,
    );
    await failsWith(
      call("<DemoArgs>", `{ ${META}, params: { a: { name: "a", format: "epoch" } } }`),
      /`params\.a\.format` is "date-time" or "duration-seconds", not "epoch"/,
    );
    await failsWith(
      call("<DemoArgs>", `{ ${META}, params: { a: { name: "a" } }, templateFields: ["gone"] }`),
      /template field "gone" of DemoOperator is not the Python name of an argument/,
    );
    await failsWith(
      call("<DemoArgs>", `{ ${META}, params: { a: { name: "a" } }, isSensor: "yes" }`),
      /`isSensor` must be true or false/,
    );
  });

  it("rejects an operator that two calls define, and a project with none", async () => {
    const twice =
      operatorSource({ a: "string" }) +
      operatorSource({ a: "string" })
        .replace(IMPORT, "")
        .replaceAll("DemoArgs", "OtherArgs")
        .replace("export const DemoOperator", "export const Other");
    await failsWith(twice, /DemoOperator is defined twice/);
    await failsWith("export const nothing = 1;\n", /no defineProviderOperator call found/);
  });
});

describe("what is read", () => {
  it("follows an aliased import and unwraps `as const` and `satisfies`", async () => {
    const project = makeProject({
      "demo.ts": `import { defineProviderOperator as define } from "@apache-airflow/ts-sdk";
export interface Args { readonly a: string }
export const First = define<Args>({
  module: "airflow.providers.ts.demo.operators.demo",
  className: "First",
  params: { a: { name: "a", required: true } },
  templateFields: ["a"],
} as const);
export const Second = define<Args>(({
  module: "airflow.providers.ts.demo.operators.demo",
  className: "Second",
  params: { a: { name: "a", required: true } },
}) satisfies object);`,
    });
    const { operators } = await read(project);
    expect(Object.keys(operators)).toEqual([
      "airflow.providers.ts.demo.operators.demo.First",
      "airflow.providers.ts.demo.operators.demo.Second",
    ]);
    expect(operators["airflow.providers.ts.demo.operators.demo.First"]!.template_fields).toEqual([
      "a",
    ]);
  });

  it("finds a call by its name when the SDK does not resolve", async () => {
    const project = makeProject(
      { "demo.ts": operatorSource({ a: "string", "b?": "JsonValue" }) },
      join(makeDirectory(), "missing.d.ts"),
    );
    const { operators } = await read(project);
    expect(operators[OPERATOR]!.args.properties).toEqual({ a: { type: "string" }, b: {} });
  });

  it("ignores a file that the project's sources import from outside the project", async () => {
    const project = makeProject({
      "demo.ts":
        `${IMPORT}\nimport "../../outside/other.js";\n` +
        operatorSource({ a: "string" }).replace(IMPORT, ""),
    });
    mkdirSync(join(project, "..", "outside"), { recursive: true });
    const outside = join(project, "..", "outside", "other.ts");
    writeFileSync(
      outside,
      `${IMPORT}\nexport const Elsewhere = defineProviderOperator<void>({ module: "x.y", className: "Elsewhere", params: {} });\n`,
    );
    directories.push(join(project, "..", "outside"));
    const { operators } = await read(project);
    expect(Object.keys(operators)).toEqual([OPERATOR]);
  });

  it("writes the operators by class path, the template fields sorted, and the same text each time", async () => {
    const source = (module: string, className: string, fields: string) =>
      `${IMPORT}
export interface ${className}Args { readonly b?: string; readonly a?: string }
export const ${className} = defineProviderOperator<${className}Args>({
  module: "${module}",
  className: "${className}",
  params: { b: { name: "b" }, a: { name: "a" } },
  templateFields: [${fields}],
  isSensor: true,
  canSkipDownstream: true,
  uiColor: "#111111",
  uiFgcolor: "#eeeeee",
});
`;
    const project = makeProject({
      "z.ts": source("airflow.providers.ts.demo.z", "Zed", '"b", "a"'),
      "a.ts": source("airflow.providers.ts.demo.a", "Alpha", '"a"'),
    });
    const first = await generateProviderSpec({ projectDir: project });
    const second = await generateProviderSpec({ projectDir: project });
    expect(first.text).toBe(second.text);
    expect(Object.keys(first.spec.operators)).toEqual([
      "airflow.providers.ts.demo.a.Alpha",
      "airflow.providers.ts.demo.z.Zed",
    ]);
    expect(first.spec.operators["airflow.providers.ts.demo.z.Zed"]).toEqual({
      is_sensor: true,
      can_skip_downstream: true,
      ui_color: "#111111",
      ui_fgcolor: "#eeeeee",
      template_fields: ["a", "b"],
      args: { type: "object", properties: { b: { type: "string" }, a: { type: "string" } } },
    });
    expect(first.spec).toMatchObject({
      spec_version: "1.0",
      package: "@acme/providers-demo",
      version: "1.2.3",
    });
  });
});

describe("a provider on the real SDK", () => {
  function fixtureProject(): string {
    const project = makeProject({}, SDK_SOURCE);
    cpSync(join(FIXTURES, "src"), join(project, "src"), { recursive: true });
    return project;
  }

  it(
    "writes the spec in the format of the Python generator",
    async () => {
      const { text } = await generateProviderSpec({ projectDir: fixtureProject() });
      expect(text).toBe(`{
  "spec_version": "1.0",
  "package": "@acme/providers-demo",
  "version": "1.2.3",
  "operators": {
    "airflow.providers.ts.demo.operators.greet.GreetOperator": {
      "is_sensor": false,
      "can_skip_downstream": false,
      "template_fields": ["demo_conn_id", "greeting", "name"],
      "args": {
        "type": "object",
        "properties": {
          "greeting": {"type": "string"},
          "name": {"type": ["string", "null"]},
          "demo_conn_id": {"type": "string", "default": "aws_default"},
          "since": {"type": "string", "format": "date-time"},
          "wait_seconds": {"type": ["number", "null"], "format": "duration-seconds"},
          "mode": {"type": "string", "enum": ["fast", "slow"]},
          "tags": {"type": "array", "items": {"type": "string"}},
          "options": {"type": "object"}
        },
        "required": ["greeting"]
      }
    },
    "airflow.providers.ts.demo.sensors.wait.WaitSensor": {
      "is_sensor": true,
      "can_skip_downstream": false,
      "ui_color": "#abcdef",
      "template_fields": ["key"],
      "args": {
        "type": "object",
        "properties": {
          "key": {"type": "string"}
        },
        "required": ["key"]
      }
    }
  }
}
`);
    },
    SLOW_MS,
  );

  it(
    "writes the file, and --check fails once the source changes",
    async () => {
      const project = fixtureProject();
      const log = vi.spyOn(console, "log").mockImplementation(() => undefined);
      await runProviderSpec(["--project", project]);
      const out = join(project, "operator-spec.json");
      expect(JSON.parse(readFileSync(out, "utf8")).operators).toHaveProperty(
        "airflow.providers.ts.demo.sensors.wait.WaitSensor",
      );
      expect(log).toHaveBeenLastCalledWith(
        expect.stringMatching(/^Wrote .*operator-spec\.json \(2 operators\)$/),
      );

      await runProviderSpec(["--project", project, "--check"]);
      expect(log).toHaveBeenLastCalledWith(
        expect.stringMatching(/operator-spec\.json is up to date$/),
      );

      const source = join(project, "src", "demo.ts");
      writeFileSync(source, readFileSync(source, "utf8").replace('"#abcdef"', '"#fedcba"'));
      await expect(runProviderSpec(["--project", project, "--check"])).rejects.toThrow(
        /operator-spec\.json is out of date; run airflow-ts-provider-spec/,
      );
      expect(readFileSync(out, "utf8")).toContain("#abcdef");
    },
    SLOW_MS,
  );
});

describe("airflow-ts-provider-spec", () => {
  const project = () => makeProject({ "demo.ts": operatorSource({ a: "string" }) });

  it("writes to --out, and --check reports a missing file", async () => {
    const dir = project();
    vi.spyOn(console, "log").mockImplementation(() => undefined);
    await expect(runProviderSpec(["--project", dir, "--check"])).rejects.toThrow(/is out of date/);
    expect(existsSync(join(dir, "operator-spec.json"))).toBe(false);
    const out = join(dir, "out", "spec.json");
    mkdirSync(dirname(out));
    await runProviderSpec(["--project", dir, "--out", out]);
    expect(JSON.parse(readFileSync(out, "utf8")).package).toBe("@acme/providers-demo");
    expect(existsSync(join(dir, "operator-spec.json"))).toBe(false);
  });

  it("does not rewrite a spec that is current", async () => {
    const dir = project();
    const log = vi.spyOn(console, "log").mockImplementation(() => undefined);
    await runProviderSpec(["--project", dir]);
    const out = join(dir, "operator-spec.json");
    utimesSync(out, 1000, 1000);
    await runProviderSpec(["--project", dir]);
    expect(log).toHaveBeenLastCalledWith(expect.stringMatching(/^Unchanged /));
    expect(statSync(out).mtimeMs).toBe(1_000_000);
  });

  it("prints the notes about left out arguments to stderr", async () => {
    const dir = makeProject({ "demo.ts": operatorSource({ a: "string", "cb?": "() => void" }) });
    vi.spyOn(console, "log").mockImplementation(() => undefined);
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    await runProviderSpec(["--project", dir]);
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('argument "cb"'));
  });

  it("reads another tsconfig with --tsconfig", async () => {
    const dir = project();
    writeFileSync(
      join(dir, "tsconfig.build.json"),
      JSON.stringify({ extends: "./tsconfig.json", include: ["src/none/**/*.ts"] }),
    );
    vi.spyOn(console, "log").mockImplementation(() => undefined);
    await expect(
      runProviderSpec(["--project", dir, "--tsconfig", "tsconfig.build.json"]),
    ).rejects.toThrow(ProviderSpecError);
  });

  it("needs a package.json and a readable tsconfig", async () => {
    const dir = makeDirectory();
    await expect(generateProviderSpec({ projectDir: dir })).rejects.toThrow(
      /package\.json does not exist/,
    );
    writeFileSync(join(dir, "package.json"), JSON.stringify({ name: "x" }));
    await expect(generateProviderSpec({ projectDir: dir })).rejects.toThrow(
      /needs a "name" and a "version"/,
    );
    writeFileSync(join(dir, "package.json"), JSON.stringify({ name: "x", version: "1.0.0" }));
    await expect(generateProviderSpec({ projectDir: dir })).rejects.toThrow(/tsconfig\.json/);
  });

  it("runs as a command, and exits 1 with the problem on stderr", () => {
    const run = (...args: string[]) =>
      spawnSync(process.execPath, ["--import", "tsx", SPEC_MAIN, ...args], { encoding: "utf8" });
    const dir = project();

    const written = run("--project", dir);
    expect(written.status).toBe(0);
    expect(written.stdout).toMatch(/^Wrote .*operator-spec\.json \(1 operators\)/);
    expect(run("--project", dir, "--check").status).toBe(0);

    const bad = run("--project", dir, "--bogus");
    expect(bad.status).toBe(1);
    expect(bad.stderr).toContain("Unknown option --bogus");
    expect(bad.stderr).toContain("Usage: airflow-ts-provider-spec");
  });

  it("prints its usage for --help", async () => {
    const log = vi.spyOn(console, "log").mockImplementation(() => undefined);
    await runProviderSpec(["--help"]);
    expect(log).toHaveBeenCalledWith(expect.stringContaining("Usage: airflow-ts-provider-spec"));
  });

  it("parses the options and rejects what it does not know", () => {
    expect(parseProviderSpecArgs([])).toEqual({
      project: ".",
      tsconfig: "tsconfig.json",
      out: undefined,
      check: false,
      help: false,
    });
    expect(
      parseProviderSpecArgs([
        "--project",
        "p",
        "--tsconfig",
        "t.json",
        "--out",
        "o.json",
        "--check",
      ]),
    ).toEqual({ project: "p", tsconfig: "t.json", out: "o.json", check: true, help: false });
    expect(() => parseProviderSpecArgs(["--out"])).toThrow(/--out requires a value/);
    expect(() => parseProviderSpecArgs(["--project", "--check"])).toThrow(
      /--project requires a value/,
    );
    expect(() => parseProviderSpecArgs(["--bogus"])).toThrow(/Unknown option --bogus/);
    expect(() => parseProviderSpecArgs(["extra"])).toThrow(/Unexpected argument extra/);
  });
});

// What the Python generator reads from the Python provider, compared with what this tool reads back
// from the committed TypeScript bindings of it. They differ only where TypeScript cannot say it: a
// default, the order of the members of a union, and a template field that is not an argument.
describe("the committed bindings of a Python provider", () => {
  const normalize = (schema: unknown): unknown => {
    if (Array.isArray(schema)) return schema.map(normalize);
    if (schema === null || typeof schema !== "object") return schema;
    const out: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(schema)) {
      if (key === "default") continue;
      if (key === "type" && Array.isArray(value)) {
        out[key] = [...new Set(value.map((type) => (type === "integer" ? "number" : type)))].sort();
      } else if (key === "type" && value === "integer") out[key] = "number";
      else if (key === "enum") out[key] = [...(value as unknown[])].sort();
      else if (key === "anyOf") {
        out[key] = (value as unknown[])
          .map(normalize)
          .sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)));
      } else out[key] = normalize(value);
    }
    return out;
  };

  it.each([
    ["providers/python/common-ai", "providers/common/ai/operator-spec.json"],
    ["providers/python/amazon", "providers/amazon/operator-spec.json"],
  ])(
    "%s reads back as %s",
    async (binding, specPath) => {
      const projectDir = join(TS_SDK_DIR, binding);
      const tsconfig = join(makeDirectory(), "tsconfig.json");
      writeFileSync(
        tsconfig,
        JSON.stringify({
          extends: join(TS_SDK_DIR, "tsconfig.json"),
          include: [join(projectDir, "src", "**", "*.ts")],
        }),
      );
      const { spec } = await generateProviderSpec({ projectDir, tsconfig });
      const original = JSON.parse(readFileSync(join(REPO_ROOT, specPath), "utf8")) as ProviderSpec;
      expect(Object.keys(spec.operators)).toEqual(Object.keys(original.operators));
      for (const [classPath, operator] of Object.entries(spec.operators)) {
        const expected = original.operators[classPath]!;
        expect(normalize({ ...operator, template_fields: undefined }), classPath).toEqual(
          normalize({ ...expected, template_fields: undefined }),
        );
        expect(operator.template_fields, classPath).toEqual(
          expected.template_fields.filter((field) => field in operator.args.properties),
        );
      }
    },
    SLOW_MS,
  );
});
