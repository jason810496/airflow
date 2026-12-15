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

import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import {
  PROVIDER_SOURCES_DIR,
  PROVIDERS_DIR,
  UnsupportedSpecError,
  findSpecFiles,
  generate,
  getFormat,
  nameArguments,
  readProvider,
  readSdkPackage,
  renderModule,
  renderPackage,
  renderType,
  splitClassPath,
  toCamelCase,
} from "../../scripts/generate-providers.mjs";

const PROVIDER = readProvider({
  spec_version: "1.0",
  package: "apache-airflow-providers-demo-kit",
  version: "2.3.4",
});

function operator(
  properties: Record<string, unknown>,
  extra: Record<string, unknown> = {},
  required: string[] = [],
) {
  return {
    is_sensor: false,
    can_skip_downstream: false,
    template_fields: [],
    args: { type: "object", properties, ...(required.length > 0 && { required }) },
    ...extra,
  };
}

function spec(operators: Record<string, unknown>, overrides: Record<string, unknown> = {}) {
  return {
    spec_version: "1.0",
    package: "apache-airflow-providers-demo-kit",
    version: "2.3.4",
    operators,
    ...overrides,
  };
}

const SDK_PACKAGE = {
  name: "@apache-airflow/ts-sdk",
  version: "1.1.0",
  engines: { node: ">=22.12" },
  devDependencies: { "@types/node": "^26.1.2", typescript: "^6.0.2" },
};

function type(schema: Record<string, unknown>, top = true): string {
  return renderType(schema, "Op.arg", new Set<string>(), top);
}

describe("toCamelCase", () => {
  it.each([
    ["bucket_name", "bucketName"],
    ["aws_conn_id", "awsConnId"],
    ["sql", "sql"],
    ["a__b", "aB"],
    ["step2_name", "step2Name"],
    ["_private_flag", "_privateFlag"],
    ["trailing_", "trailing_"],
  ])("%s becomes %s", (name, expected) => {
    expect(toCamelCase(name)).toBe(expected);
  });
});

describe("readProvider", () => {
  it("names the package and the Python provider from the spec's distribution", () => {
    expect(PROVIDER).toEqual({
      slug: "demo-kit",
      id: "demo.kit",
      pythonPackage: "apache-airflow-providers-demo-kit",
      version: "2.3.4",
      npmName: "@apache-airflow/providers-python-demo-kit",
    });
  });

  it("rejects a spec of a major version it does not read", () => {
    expect(() =>
      readProvider({ spec_version: "2.0", package: "apache-airflow-providers-x", version: "1" }),
    ).toThrow(/version 2\.0; this generator reads version 1\.x/);
  });

  it("rejects a distribution that is not a provider", () => {
    expect(() => readProvider({ spec_version: "1.0", package: "requests", version: "1" })).toThrow(
      UnsupportedSpecError,
    );
  });
});

describe("splitClassPath", () => {
  it("returns the module, the class and the module's path inside the provider", () => {
    expect(splitClassPath("airflow.providers.demo.kit.aws.operators.s3.S3Op", PROVIDER)).toEqual({
      module: "airflow.providers.demo.kit.aws.operators.s3",
      className: "S3Op",
      path: "aws/operators/s3",
    });
  });

  it("rejects an operator of another provider", () => {
    expect(() => splitClassPath("airflow.providers.other.operators.x.Op", PROVIDER)).toThrow(
      /not in a module of provider demo.kit/,
    );
  });
});

describe("renderType", () => {
  it.each([
    [{ type: "string" }, "string"],
    [{ type: "integer" }, "number"],
    [{ type: "number" }, "number"],
    [{ type: "boolean" }, "boolean"],
    [{ type: "null" }, "null"],
    [{ type: ["string", "null"] }, "string | null"],
    [{ type: ["boolean", "string", "null"] }, "boolean | string | null"],
    [{ type: ["integer", "number"] }, "number"],
    [{ enum: ["a", "b"] }, '"a" | "b"'],
    [{ type: "integer", enum: [1, 2, null] }, "1 | 2 | null"],
    [
      { anyOf: [{ type: "string" }, { type: "array", items: { type: "string" } }] },
      "string | readonly (string)[]",
    ],
    [{ type: "array", items: { type: "number" } }, "readonly (number)[]"],
    [{ type: ["array", "null"], items: { type: "string" } }, "readonly (string)[] | null"],
    [
      { type: "array", prefixItems: [{ type: "string" }, { type: "integer" }] },
      "readonly [string, number]",
    ],
    [
      { type: "object", additionalProperties: { type: "string" } },
      "Readonly<Record<string, string>>",
    ],
    [
      {
        type: "object",
        properties: { id: { type: "string" }, "x-y": { type: ["integer", "null"] } },
        required: ["id"],
      },
      '{ readonly id: string; readonly "x-y"?: number | null }',
    ],
  ])("%j is %s", (schema, expected) => {
    expect(type(schema)).toBe(expected);
  });

  it("types a schema with no type, an array with no items and a bare object as JSON", () => {
    const uses = new Set<string>();

    expect(renderType({}, "Op.arg", uses)).toBe("JsonValue");
    expect(renderType({ type: "array" }, "Op.arg", uses)).toBe("readonly (JsonValue)[]");
    expect(renderType({ type: ["object", "null"] }, "Op.arg", uses)).toBe(
      "Readonly<Record<string, JsonValue>> | null",
    );
    expect([...uses]).toEqual(["JsonValue"]);
  });

  it("names no SDK type for a plain scalar", () => {
    const uses = new Set<string>();

    renderType({ type: "string" }, "Op.arg", uses);

    expect(uses.size).toBe(0);
  });

  it("types a date-time at the top of an argument as a Date, alone or nullable", () => {
    expect(type({ type: "string", format: "date-time" })).toBe("Date");
    expect(type({ type: ["string", "null"], format: "date-time" })).toBe("Date | null");
  });

  it("types a duration at the top of an argument as a number of seconds", () => {
    expect(type({ type: "number", format: "duration-seconds" })).toBe("number");
    expect(type({ type: ["number", "null"], format: "duration-seconds" })).toBe("number | null");
  });

  it("refuses a format below the top of an argument", () => {
    expect(() => type({ type: "array", items: { type: "string", format: "date-time" } })).toThrow(
      /only supported at the top of an argument/,
    );
    expect(() => type({ type: "string", format: "date-time" }, false)).toThrow(
      UnsupportedSpecError,
    );
  });

  it("refuses an object that has both properties and additionalProperties", () => {
    expect(() =>
      type({
        type: "object",
        properties: { a: { type: "string" } },
        additionalProperties: { type: "string" },
      }),
    ).toThrow(/both properties and additionalProperties/);
  });

  it("refuses a type it does not know", () => {
    expect(() => type({ type: "bytes" })).toThrow(/the type "bytes" is not supported/);
  });
});

describe("getFormat", () => {
  it("reads a format that matches the type", () => {
    expect(getFormat({ type: "string", format: "date-time" }, "Op.a")).toBe("date-time");
    expect(getFormat({ type: ["integer", "null"], format: "duration-seconds" }, "Op.a")).toBe(
      "duration-seconds",
    );
    expect(getFormat({ type: "string" }, "Op.a")).toBeUndefined();
  });

  it.each([
    [{ type: "number", format: "date-time" }],
    [{ type: "string", format: "duration-seconds" }],
    [{ type: "string", format: "uri" }],
    [{ anyOf: [{ type: "string" }], format: "date-time" }],
  ])("rejects %j", (schema) => {
    expect(() => getFormat(schema, "Op.a")).toThrow(UnsupportedSpecError);
  });
});

describe("nameArguments", () => {
  it("maps each Python name to its camel case", () => {
    expect([...nameArguments(["bucket_name", "key"], "Op")]).toEqual([
      ["bucket_name", "bucketName"],
      ["key", "key"],
    ]);
  });

  it("keeps a reserved word as the key, which an object accepts", () => {
    expect([...nameArguments(["class", "default", "delete"], "Op").values()]).toEqual([
      "class",
      "default",
      "delete",
    ]);
  });

  it("adds an underscore to a name that another argument already has", () => {
    expect([...nameArguments(["foo_bar", "fooBar", "foo__bar"], "Op").values()]).toEqual([
      "fooBar",
      "fooBar_",
      "fooBar__",
    ]);
  });

  it("does not let an argument set the prototype of the params object", () => {
    expect([...nameArguments(["__proto__"], "Op").values()]).toEqual(["__proto___"]);
  });
});

describe("renderModule", () => {
  const MODULE = "airflow.providers.demo.kit.operators.store";

  async function render(operators: Record<string, unknown>): Promise<string> {
    return renderModule(MODULE, Object.entries(operators), PROVIDER);
  }

  it("writes an arguments interface and a binding without a class", async () => {
    const source = await render({
      [`${MODULE}.PutOperator`]: operator(
        {
          bucket: { type: "string" },
          replace: { type: "boolean", default: false },
          region_name: { type: ["string", "null"] },
        },
        { template_fields: ["bucket", "region_name"], ui_color: "#ffd700" },
        ["bucket"],
      ),
    });

    expect(source).toContain("export interface PutOperatorArgs {");
    expect(source).toContain("readonly bucket: string;");
    expect(source).toContain("/** Defaults to `false`. */\n  readonly replace?: boolean;");
    expect(source).toContain("readonly regionName?: string | null;");
    expect(source).toContain(
      "export const PutOperator = defineProviderOperator<PutOperatorArgs>({",
    );
    expect(source).toContain(`module: "${MODULE}",`);
    expect(source).toContain('className: "PutOperator",');
    expect(source).toContain('bucket: { name: "bucket", required: true },');
    expect(source).toContain('regionName: { name: "region_name" },');
    expect(source).toContain('templateFields: ["bucket", "region_name"],');
    expect(source).toContain('uiColor: "#ffd700",');
    expect(source).not.toContain("isSensor");
    expect(source).not.toContain("canSkipDownstream");
    expect(source).not.toContain("JsonValue");
    expect(source).toContain('import { defineProviderOperator } from "@apache-airflow/ts-sdk";');
    expect(source).toContain(`// Source: ${MODULE} of apache-airflow-providers-demo-kit 2.3.4.`);
  });

  it("marks a sensor and an operator that skips downstream tasks", async () => {
    const source = await render({
      [`${MODULE}.WaitSensor`]: operator({}, { is_sensor: true, ui_fgcolor: "#fff" }),
      [`${MODULE}.PickOperator`]: operator({}, { can_skip_downstream: true }),
    });

    const [sensor, picker] = source.split("export type PickOperatorArgs");
    expect(sensor).toContain("isSensor: true,");
    expect(sensor).toContain('uiFgcolor: "#fff",');
    expect(sensor).not.toContain("canSkipDownstream");
    expect(picker).toContain("canSkipDownstream: true,");
    expect(picker).not.toContain("isSensor");
  });

  it("writes the format of a date-time and of a duration into the params", async () => {
    const source = await render({
      [`${MODULE}.TimedOperator`]: operator({
        start: { type: ["string", "null"], format: "date-time" },
        every: { type: "number", format: "duration-seconds", default: 30 },
      }),
    });

    expect(source).toContain("readonly start?: Date | null;");
    expect(source).toContain("readonly every?: number;");
    expect(source).toContain('start: { name: "start", format: "date-time" },');
    expect(source).toContain('every: { name: "every", format: "duration-seconds" },');
  });

  it("drops a template field that is not an argument", async () => {
    const source = await render({
      [`${MODULE}.PutOperator`]: operator(
        { key: { type: "string" } },
        { template_fields: ["key", "attribute_only"] },
      ),
    });

    expect(source).toContain('templateFields: ["key"],');
    expect(source).not.toContain("attribute_only");
  });

  it("imports JsonValue only when a type needs it", async () => {
    const source = await render({
      [`${MODULE}.PutOperator`]: operator({ extra: { type: ["object", "null"] } }),
    });

    expect(source).toContain(
      'import { defineProviderOperator, type JsonValue } from "@apache-airflow/ts-sdk";',
    );
    expect(source).toContain("readonly extra?: Readonly<Record<string, JsonValue>> | null;");
  });

  it("writes an operator with no arguments as an empty record", async () => {
    const source = await render({ [`${MODULE}.IdleOperator`]: operator({}) });

    expect(source).toContain("export type IdleOperatorArgs = Record<never, never>;");
    expect(source).toContain("params: {},");
  });

  it("leaves a long default and a default that would end the comment out of the docs", async () => {
    const source = await render({
      [`${MODULE}.PutOperator`]: operator({
        long: { type: "string", default: "x".repeat(80) },
        tricky: { type: "string", default: "a*/b" },
      }),
    });

    expect(source).not.toContain("Defaults to");
  });

  it("is already formatted as Prettier writes it", async () => {
    const operators = {
      [`${MODULE}.PutOperator`]: operator(
        Object.fromEntries(
          Array.from({ length: 12 }, (_, i) => [
            `argument_number_${i}`,
            { type: ["string", "null"] },
          ]),
        ),
        { template_fields: Array.from({ length: 12 }, (_, i) => `argument_number_${i}`) },
      ),
    };

    const source = await render(operators);

    expect(source).toContain("templateFields: [\n");
    expect(await render(operators)).toBe(source);
  });
});

describe("renderPackage", () => {
  const OWN_DOCS = { license: "LICENSE TEXT\n", notice: "NOTICE TEXT\n" };
  const ops = {
    "airflow.providers.demo.kit.operators.b.BOp": operator({}),
    "airflow.providers.demo.kit.sub.operators.a.AOp": operator({}),
    "airflow.providers.demo.kit.operators.b.AnotherOp": operator({}),
  };

  it("writes one module per Python module, at its path", async () => {
    const { files } = await renderPackage(spec(ops), SDK_PACKAGE, OWN_DOCS);

    expect([...files.keys()].sort()).toEqual([
      "LICENSE",
      "NOTICE",
      "README.md",
      "package.json",
      "src/operators/b.ts",
      "src/sub/operators/a.ts",
      "tsconfig.build.json",
    ]);
    expect(files.get("src/operators/b.ts")).toMatch(/AnotherOp[\s\S]*BOp/);
    expect(files.get("LICENSE")).toBe("LICENSE TEXT\n");
  });

  it("follows the provider's version and peer-depends on the SDK", async () => {
    const { files } = await renderPackage(spec(ops), SDK_PACKAGE, OWN_DOCS);
    const manifest = JSON.parse(files.get("package.json") ?? "{}");

    expect(manifest).toMatchObject({
      name: "@apache-airflow/providers-python-demo-kit",
      version: "2.3.4",
      type: "module",
      exports: { "./*": { types: "./dist/*.d.ts", default: "./dist/*.js" } },
      peerDependencies: { "@apache-airflow/ts-sdk": "^1.1.0" },
      devDependencies: { "@apache-airflow/ts-sdk": "workspace:*" },
    });
    expect(manifest).not.toHaveProperty("airflow");
    expect(manifest).not.toHaveProperty("dependencies");
  });

  it("lists every operator in the README with the subpath to import it from", async () => {
    const { files } = await renderPackage(spec(ops), SDK_PACKAGE, OWN_DOCS);
    const readme = files.get("README.md") ?? "";

    expect(readme).toContain(
      "| `AOp` | `@apache-airflow/providers-python-demo-kit/sub/operators/a` |",
    );
    expect(readme).toContain("| `BOp` | `@apache-airflow/providers-python-demo-kit/operators/b` |");
    expect(readme).toContain(
      'import { AnotherOp } from "@apache-airflow/providers-python-demo-kit/operators/b";',
    );
  });

  it("is the same on every run, whatever order the spec lists its operators in", async () => {
    const reversed = Object.fromEntries(Object.entries(ops).reverse());

    const first = await renderPackage(spec(ops), SDK_PACKAGE, OWN_DOCS);
    const second = await renderPackage(spec(reversed), SDK_PACKAGE, OWN_DOCS);

    expect([...second.files]).toEqual([...first.files]);
  });

  it("rejects a spec without operators", async () => {
    await expect(renderPackage(spec({}), SDK_PACKAGE, OWN_DOCS)).rejects.toThrow(/no operators/);
  });
});

describe("generate", () => {
  let dir: string;
  let specFile: string;

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), "generate-providers-"));
    specFile = join(dir, "operator-spec.json");
    writeFileSync(
      specFile,
      JSON.stringify(
        spec({ "airflow.providers.demo.kit.operators.s.SOp": operator({ a: { type: "string" } }) }),
      ),
    );
  });

  afterEach(() => {
    rmSync(dir, { recursive: true, force: true });
  });

  it("writes the package, then reports nothing to change", async () => {
    const providersDir = join(dir, "out");

    const written = await generate({
      specFiles: [specFile],
      providersDir,
      sdkPackage: SDK_PACKAGE,
    });
    const again = await generate({
      specFiles: [specFile],
      providersDir,
      sdkPackage: SDK_PACKAGE,
      check: true,
    });

    expect(written.length).toBe(6);
    expect(existsSync(join(providersDir, "demo-kit", "src", "operators", "s.ts"))).toBe(true);
    expect(again).toEqual([]);
  });

  it("with check, reports what differs and writes nothing", async () => {
    const providersDir = join(dir, "out");

    const changed = await generate({
      specFiles: [specFile],
      providersDir,
      sdkPackage: SDK_PACKAGE,
      check: true,
    });

    expect(changed.length).toBe(6);
    expect(existsSync(providersDir)).toBe(false);
  });

  it("rewrites an edited file and removes a file no spec produces", async () => {
    const providersDir = join(dir, "out");
    await generate({ specFiles: [specFile], providersDir, sdkPackage: SDK_PACKAGE });
    const module = join(providersDir, "demo-kit", "src", "operators", "s.ts");
    const stale = join(providersDir, "demo-kit", "src", "operators", "gone.ts");
    writeFileSync(module, "// edited\n");
    writeFileSync(stale, "export {};\n");
    mkdirSync(join(providersDir, "demo-kit", "node_modules"), { recursive: true });
    writeFileSync(join(providersDir, "demo-kit", "node_modules", "kept.js"), "");

    const changed = await generate({
      specFiles: [specFile],
      providersDir,
      sdkPackage: SDK_PACKAGE,
    });

    expect(changed.sort()).toEqual([stale, module].sort());
    expect(readFileSync(module, "utf8")).toContain("export interface SOpArgs");
    expect(existsSync(stale)).toBe(false);
    expect(existsSync(join(providersDir, "demo-kit", "node_modules", "kept.js"))).toBe(true);
  });
});

describe("findSpecFiles", () => {
  it("finds the spec of a provider, nested or not, and skips a provider with none", () => {
    const root = mkdtempSync(join(tmpdir(), "find-specs-"));
    try {
      for (const provider of ["amazon", "common/ai", "google"]) {
        mkdirSync(join(root, provider), { recursive: true });
        writeFileSync(join(root, provider, "provider.yaml"), "");
      }
      writeFileSync(join(root, "amazon", "operator-spec.json"), "{}");
      writeFileSync(join(root, "common", "ai", "operator-spec.json"), "{}");

      expect(findSpecFiles(root)).toEqual([
        join(root, "amazon", "operator-spec.json"),
        join(root, "common", "ai", "operator-spec.json"),
      ]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});

describe("the committed packages", () => {
  it("are what the generator writes from the operator specs of the providers", async () => {
    const specFiles = findSpecFiles(PROVIDER_SOURCES_DIR);

    const changed = await generate({
      specFiles,
      providersDir: PROVIDERS_DIR,
      sdkPackage: readSdkPackage(),
      check: true,
    });

    expect(specFiles.length).toBeGreaterThan(0);
    expect(changed, "run `pnpm run generate:providers` in ts-sdk").toEqual([]);
  }, 60_000);
});
