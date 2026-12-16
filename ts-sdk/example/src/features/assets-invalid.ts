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

// A Dag the Dag processor refuses: its timetable class is not one that a plugin registers.

import { Bundle, Dag } from "@apache-airflow/ts-sdk";
import { timetableRef } from "@apache-airflow/ts-sdk/python";

export const dag = new Dag("ts_assets_invalid", {
  schedule: timetableRef("ts_example_timetables.UnregisteredTimetable"),
  startDate: new Date("2026-01-01T00:00:00Z"),
  catchup: false,
  tags: ["typescript", "assets"],
  queue: "typescript",
});

dag.task("noop", async () => "never parsed")();

await new Bundle(dag).serve();
