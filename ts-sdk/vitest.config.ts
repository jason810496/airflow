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

import { fileURLToPath } from "node:url";

import { defineConfig } from "vitest/config";

export default defineConfig({
  resolve: {
    alias: {
      // `example/` imports the package by name, which resolves to the built
      // `dist/`. A test that reaches into both would hold two copies of the
      // SDK, and a Dag from one is not an instance of the other's class.
      // Tests run against the sources, so the example does too.
      "@apache-airflow/ts-sdk": fileURLToPath(new URL("./src/index.ts", import.meta.url)),
      "@apache-airflow/ts-sdk/coordinator": fileURLToPath(
        new URL("./src/coordinator/index.ts", import.meta.url),
      ),
      "@apache-airflow/ts-sdk/deadlines": fileURLToPath(
        new URL("./src/sdk/deadlines.ts", import.meta.url),
      ),
      "@apache-airflow/ts-sdk/hitl": fileURLToPath(new URL("./src/hitl/index.ts", import.meta.url)),
      "@apache-airflow/ts-sdk/mappers": fileURLToPath(
        new URL("./src/sdk/mappers.ts", import.meta.url),
      ),
      "@apache-airflow/ts-sdk/python": fileURLToPath(
        new URL("./src/sdk/python.ts", import.meta.url),
      ),
      "@apache-airflow/ts-sdk/schedules": fileURLToPath(
        new URL("./src/sdk/schedules.ts", import.meta.url),
      ),
      // The TypeScript amazon provider, read from its sources like the SDK.
      "@apache-airflow/providers-amazon": fileURLToPath(
        new URL("./providers/amazon/src", import.meta.url),
      ),
      // The generated Python provider bindings, read from their sources like the SDK.
      "@apache-airflow/providers-python-amazon": fileURLToPath(
        new URL("./providers/python/amazon/src", import.meta.url),
      ),
      "@apache-airflow/providers-python-common-ai": fileURLToPath(
        new URL("./providers/python/common-ai/src", import.meta.url),
      ),
    },
  },
  test: {
    include: [
      "tests/**/*.test.ts",
      "storage/tests/**/*.test.ts",
      "providers/amazon/tests/**/*.test.ts",
      "scripts/**/*.test.mjs",
    ],
  },
});
