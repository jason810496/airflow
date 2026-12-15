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

import { describe, expect, it } from "vitest";

import { globToRegExp, wildcardStart } from "../src/glob.js";

describe("wildcardStart", () => {
  it.each([
    ["runs/a.json", 11],
    ["runs/*.json", 5],
    ["runs/a?.json", 6],
    ["runs/[ab].json", 5],
    ["", 0],
  ])("finds the first wildcard of %j at %i", (pattern, expected) => {
    expect(wildcardStart(pattern)).toBe(expected);
  });
});

describe("globToRegExp", () => {
  it.each([
    ["runs/*.json", "runs/a.json", true],
    ["runs/*.json", "runs/deep/a.json", true],
    ["runs/*.json", "runs/a.txt", false],
    ["runs/*.json", "other/runs/a.json", false],
    ["a?c", "abc", true],
    ["a?c", "ac", false],
    ["a?c", "abbc", false],
    ["file[12].txt", "file2.txt", true],
    ["file[12].txt", "file3.txt", false],
    ["file[!12].txt", "file3.txt", true],
    ["file[!12].txt", "file1.txt", false],
    ["file[a-c].txt", "fileb.txt", true],
    ["a[]]b", "a]b", true],
    ["a[!]]b", "a]b", false],
    ["a[!]]b", "axb", true],
    ["a[b", "a[b", true],
    ["a.b", "a.b", true],
    ["a.b", "axb", false],
    ["a+b(c)", "a+b(c)", true],
    ["a$b", "a$b", true],
    ["a{1}", "a{1}", true],
    ["a|b", "a|b", true],
    ["a|b", "a", false],
    ["line*", "line1\nline2", true],
  ])("matches %j against %j: %s", (pattern, key, expected) => {
    expect(globToRegExp(pattern).test(key)).toBe(expected);
  });

  it("matches the whole key", () => {
    expect(globToRegExp("abc").test("abcd")).toBe(false);
    expect(globToRegExp("abc").test("xabc")).toBe(false);
  });
});
