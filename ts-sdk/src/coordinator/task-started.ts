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

// What the runtime tells the supervisor about the task it is about to run, as its first message.
// Listeners are Python, so the supervisor has its Python sidecar call them for a task of a Dag
// definition, and builds the task and Dag that a listener reads from this message.

import type { TaskAssetsState } from "./assets.js";
import { parseFrameError } from "./client.js";
import type { CommChannel } from "./comm-channel.js";
import type { LogChannel } from "./log-channel.js";
import type { PlaceholderDag, TaskStarted } from "./protocol.js";
import { taskTypeOf } from "./serde.js";
import type { JsonValue } from "../sdk/client-types.js";
import { getDagTaskRecords, type Dag } from "../sdk/dag.js";
import { errorMessage } from "../sdk/error-message.js";
import { Timetable, timetableParseForm } from "../sdk/timetable.js";

const DEFAULT_OWNER = "airflow";
const BUILT_IN_TIMETABLES = "airflow.timetables";

// The stored form `{__type, __var}` of a timetable that a cron string, no schedule, `@once` or
// `@continuous` gives. A listener reads `serialize()` and `summary` of it, as of a Python Dag's. A
// cron string gets the trigger timetable, which Airflow builds unless `create_cron_data_intervals`
// is set. A `Timetable` goes as the class path and keyword arguments the Dag declared.
function placeholderTimetable(schedule: unknown): Record<string, JsonValue> {
  if (schedule instanceof Timetable) return { ...timetableParseForm(schedule) };
  const stored = (type: string, data: Record<string, JsonValue> = {}) => ({
    __type: `${BUILT_IN_TIMETABLES}.${type}`,
    __var: data,
  });
  if (schedule === undefined || schedule === null) return stored("simple.NullTimetable");
  if (schedule === "@once") return stored("simple.OnceTimetable");
  if (schedule === "@continuous") return stored("simple.ContinuousTimetable");
  return stored("trigger.CronTriggerTimetable", {
    expression: String(schedule),
    timezone: "UTC",
    interval: 0,
    run_immediately: false,
  });
}

// Python's `DAG.owner`: the owners of the Dag's tasks.
function dagOwner(dag: Dag): string {
  const owners = new Set(
    [...getDagTaskRecords(dag).values()].map((record) => record.spec.owner ?? DEFAULT_OWNER),
  );
  return [...owners].sort().join(", ");
}

function placeholderDag(dag: Dag): PlaceholderDag {
  return {
    owner: dagOwner(dag),
    tags: [...(dag.spec.tags ?? [])],
    timetable: placeholderTimetable(dag.spec.schedule),
  };
}

/**
 * Internal: the message that describes task `taskId` of `dag`. The assets are the ones the task
 * declares, which the supervisor's sidecar normalizes when it builds the task for a listener.
 */
export function buildTaskStarted(dag: Dag, taskId: string, assets: TaskAssetsState): TaskStarted {
  const record = getDagTaskRecords(dag).get(taskId);
  const { inlets, outlets } = assets.declared();
  return {
    type: "TaskStarted",
    task_type: record === undefined ? "Task" : taskTypeOf(record),
    owner: record?.spec.owner ?? DEFAULT_OWNER,
    inlets,
    outlets,
    dag: placeholderDag(dag),
  };
}

/**
 * Internal: send `started`, and wait for the supervisor to take it. A listener hook cannot fail a
 * task, so a message that is refused or cannot be sent is logged and the task runs on.
 */
export async function sendTaskStarted(
  comm: CommChannel,
  logs: LogChannel,
  started: TaskStarted,
): Promise<void> {
  try {
    const err = parseFrameError(await comm.request(started));
    if (err) logs.warning("Supervisor did not take TaskStarted", { error: err.code });
  } catch (err) {
    logs.warning("Could not send TaskStarted", { error: errorMessage(err) });
  }
}
