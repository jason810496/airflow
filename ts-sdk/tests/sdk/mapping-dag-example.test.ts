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

// The shipped task mapping example, built and serialized.
//
// `mapping.test.ts` covers each construct on a Dag written for it alone; this reads the example an
// author is pointed at, and the handlers the bundle registers for its Python counterpart. The
// Airflow suites run both end to end.

import { describe, expect, it } from "vitest";
import { serializeDag } from "../../src/coordinator/serde.js";
import { Bundle, bundleDags } from "../../src/sdk/bundle.js";
import { finalizeDag } from "../../src/sdk/dag.js";
import { dag } from "../../example/src/mapping.js";
import { mappingStubHandlers } from "../../example/src/mapping-stubs.js";

type Json = Record<string, unknown>;

const FILELOC = "/bundles/example/bundle.min.mjs";

function serializedTasks() {
  const json = serializeDag(dag, FILELOC, "bundle.min.mjs") as Json;
  const tasks = json["tasks"] as { __var: Json }[];
  return new Map(tasks.map(({ __var }) => [__var["task_id"] as string, __var]));
}

describe("the task mapping example", () => {
  it("is fully laid out, so reading it raises nothing", () => {
    expect(() => finalizeDag(dag)).not.toThrow();
  });

  it("is served by the same bundle as the handlers of its Python counterpart", () => {
    const bundle = new Bundle(dag, ...mappingStubHandlers);

    expect([...bundleDags(bundle).keys()]).toEqual(["typescript_mapping_example"]);
    expect(
      bundle.getTaskHandler("typescript_mapping_stub_example", "per_region.second"),
    ).toBeTypeOf("function");
  });

  describe("serializes", () => {
    it("each mapped task as one that expands, and the reduce as one that does not", () => {
      const tasks = serializedTasks();

      const mapped = [...tasks].filter(([, task]) => task["_is_mapped"] === true).map(([id]) => id);

      expect(mapped.sort()).toEqual(
        ["audit", "grid", "locate", "measure", "pair", "picky", "sized", "tag"].sort(),
      );
    });

    it("expand's arguments as one param binding each, partial's first", () => {
      const tasks = serializedTasks();

      expect(tasks.get("measure")?.["_arg_bindings"]).toEqual([
        { name: "bucket", kind: "param" },
        { name: "path", kind: "param" },
      ]);
      expect(tasks.get("grid")?.["_arg_bindings"]).toEqual([
        { name: "x", kind: "param" },
        { name: "y", kind: "param" },
      ]);
    });

    it("expandKwargs as a kwargs binding with no name, after partial's param bindings", () => {
      const tasks = serializedTasks();

      expect(tasks.get("sized")?.["_arg_bindings"]).toEqual([{ kind: "kwargs" }]);
      expect(tasks.get("locate")?.["_arg_bindings"]).toEqual([
        { name: "bucket", kind: "param" },
        { kind: "kwargs" },
      ]);
    });

    it("a reduce as a sequence binding on the mapped task", () => {
      expect(serializedTasks().get("summarize")?.["_arg_bindings"]).toEqual([
        { name: "sizes", kind: "sequence", task_id: "measure" },
      ]);
    });

    it("the zip's padding as the fill value, and map callables as source text", () => {
      const tasks = serializedTasks();
      const pair = tasks.get("pair")?.["op_kwargs_expand_input"] as Json;
      const measure = tasks.get("measure")?.["op_kwargs_expand_input"] as Json;

      expect(JSON.stringify(pair)).toContain('"fillvalue":null');
      expect(JSON.stringify(measure)).toContain("(path) => path.trim()");
    });
  });
});
