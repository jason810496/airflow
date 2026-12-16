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

// The Dag run as the SDK shows it, built from the run Airflow sends with a task's run context or with
// a callback request.

import type { DagRun as WireDagRun } from "../generated/supervisor.js";
import type { DagRun } from "../sdk/task.js";
import type { LogChannel } from "./log-channel.js";

/** The date-time Airflow sent, or `null` when it sent none or one that does not parse. */
export function toDate(value: string | null | undefined, logs: LogChannel): Date | null {
  if (!value) return null;
  const date = new Date(value);
  if (!Number.isNaN(date.getTime())) return date;
  logs.warning("Ignoring unparsable date-time in run context", { value });
  return null;
}

/** Internal: the read-only Dag run that a task or a callback reads. */
export function buildDagRun(run: WireDagRun, logs: LogChannel): DagRun {
  return Object.freeze({
    dagId: run.dag_id,
    runId: run.run_id,
    logicalDate: toDate(run.logical_date, logs),
    dataIntervalStart: toDate(run.data_interval_start, logs),
    dataIntervalEnd: toDate(run.data_interval_end, logs),
    runAfter: new Date(run.run_after),
    runType: run.run_type,
    conf: (run.conf ?? {}) as DagRun["conf"],
    startDate: toDate(run.start_date, logs),
    clearNumber: run.clear_number ?? 0,
    partitionKey: run.partition_key ?? null,
    partitionDate: toDate(run.partition_date, logs),
    triggeringUserName: run.triggering_user_name ?? null,
    note: run.note ?? null,
  });
}
