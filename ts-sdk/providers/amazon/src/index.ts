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

import { registerProvider } from "@apache-airflow/ts-sdk";

// The provider runner imports this module for every package with an `airflow` field, so it names
// what the provider offers and loads each module on first use.
registerProvider({
  provider: "ts.amazon",
  pythonPackage: "apache-airflow-providers-ts-amazon",
  operators: {
    "airflow.providers.ts.amazon.operators.s3.S3ListOperator": async () =>
      (await import("./operators/s3.js")).S3ListOperator,
    "airflow.providers.ts.amazon.operators.s3.S3CreateObjectOperator": async () =>
      (await import("./operators/s3.js")).S3CreateObjectOperator,
    "airflow.providers.ts.amazon.operators.s3.S3ReadObjectOperator": async () =>
      (await import("./operators/s3.js")).S3ReadObjectOperator,
    "airflow.providers.ts.amazon.sensors.s3.S3KeySensor": async () =>
      (await import("./sensors/s3.js")).S3KeySensor,
  },
  hooks: { aws: async () => (await import("./hooks/s3.js")).S3Hook },
});
