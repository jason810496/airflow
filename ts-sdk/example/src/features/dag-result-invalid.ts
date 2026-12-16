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

// A Dag the Dag processor refuses: `quiet` is a Dag result but pushes no return value.

import { Bundle, Dag } from "@apache-airflow/ts-sdk";

export const dag = new Dag("ts_dag_result_invalid", {
  catchup: false,
  tags: ["typescript", "dag-result"],
  queue: "typescript",
});

dag.task("quiet", async () => 1, { returnsDagResult: true, doXcomPush: false })();

await new Bundle(dag).serve();
