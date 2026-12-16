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

// Runs the callback functions of a Dag, an interrupted task or a missed deadline. Airflow starts the
// runtime for these with a callback request as its first message, instead of a task, and the exit
// code is the outcome: a callback that throws, or a Dag, task or deadline function that this bundle
// does not hold, makes the run fail. The functions of a task's own run belong to the task runtime.

import { createCallbackClient } from "./callback-client.js";
import { createCoordinatorClient, type ClientTarget } from "./client.js";
import type { CommChannel } from "./comm-channel.js";
import { buildDagRun } from "./dag-run.js";
import type { LogChannel } from "./log-channel.js";
import type { CallbackStartupDetails } from "./protocol.js";
import { bundleDags, type Bundle } from "../sdk/bundle.js";
import type { CallbackContext, CallbackFn } from "../sdk/callbacks.js";
import { toCallbackList } from "../sdk/dag-callbacks.js";
import { finalizeDag, getDagTaskRecords } from "../sdk/dag.js";
import { errorMessage, errorStack } from "../sdk/error-message.js";
import { runInCallbackScope } from "../sdk/task.js";

function dagIdOf(request: CallbackStartupDetails): string {
  return request.type === "TaskCallbackStartupDetails" ? request.ti.dag_id : request.dag_id;
}

function functionsOf(label: string, value: unknown): readonly CallbackFn[] {
  return toCallbackList(label, value).filter(
    (callback): callback is CallbackFn => typeof callback === "function",
  );
}

/**
 * The functions to run, in the order they were declared. A Python callback is left out, since
 * Airflow runs it apart. Throws when the bundle does not hold what the request names.
 */
function selectCallbacks(request: CallbackStartupDetails, bundle: Bundle): readonly CallbackFn[] {
  const dagId = dagIdOf(request);
  const dag = bundleDags(bundle).get(dagId);
  if (dag === undefined) throw new Error(`Dag "${dagId}" is not declared in this bundle`);
  switch (request.type) {
    case "TaskCallbackStartupDetails": {
      finalizeDag(dag);
      const taskId = request.ti.task_id;
      const record = getDagTaskRecords(dag).get(taskId);
      if (record === undefined) throw new Error(`Task "${taskId}" is not a task of Dag "${dagId}"`);
      if (request.state !== "failed" && request.state !== "up_for_retry") {
        throw new Error(`A task callback runs for a failed or retried task, not ${request.state}`);
      }
      const field = request.state === "failed" ? "onFailureCallback" : "onRetryCallback";
      return functionsOf(`${field} of task "${taskId}"`, record.spec[field]);
    }
    case "DagCallbackStartupDetails": {
      if (request.state !== "success" && request.state !== "failed") {
        throw new Error(`A Dag callback runs for a Dag run that ended, not ${request.state}`);
      }
      const field = request.state === "success" ? "onSuccessCallback" : "onFailureCallback";
      return functionsOf(`${field} of Dag "${dagId}"`, dag.spec[field]);
    }
    case "DeadlineCallbackStartupDetails": {
      const alert = dag.spec.deadline?.find(
        ({ callback }) => typeof callback === "function" && callback.name === request.path,
      );
      if (alert === undefined) {
        throw new Error(
          `Dag "${dagId}" has no deadline alert that calls a function named "${request.path}"`,
        );
      }
      return [alert.callback as CallbackFn];
    }
  }
}

function buildCallbackContext(request: CallbackStartupDetails, logs: LogChannel): CallbackContext {
  switch (request.type) {
    case "TaskCallbackStartupDetails": {
      const { ti } = request;
      const run = request.ti_context?.dag_run;
      return Object.freeze({
        source: "task",
        ti: Object.freeze({
          taskId: ti.task_id,
          mapIndex: ti.map_index ?? -1,
          tryNumber: ti.try_number,
          dagId: ti.dag_id,
          runId: ti.run_id,
          dagRun: run === undefined ? null : buildDagRun(run, logs),
        }),
        dagRun: null,
        error: request.error ?? null,
        reason: null,
        deadline: null,
      });
    }
    case "DagCallbackStartupDetails":
      return Object.freeze({
        source: "dag",
        ti: null,
        dagRun: request.dag_run == null ? null : buildDagRun(request.dag_run, logs),
        error: null,
        reason: request.reason ?? null,
        deadline: null,
      });
    case "DeadlineCallbackStartupDetails":
      return Object.freeze({
        source: "deadline",
        ti: null,
        dagRun: buildDagRun(request.dag_run, logs),
        error: null,
        reason: null,
        deadline: Object.freeze({
          id: request.deadline.id,
          deadlineTime: new Date(request.deadline.deadline_time),
        }),
      });
  }
}

function clientTargetOf(request: CallbackStartupDetails): { target: ClientTarget; tiId: string } {
  if (request.type === "TaskCallbackStartupDetails") {
    const { ti } = request;
    const target = {
      ti: {
        dagId: ti.dag_id,
        runId: ti.run_id,
        taskId: ti.task_id,
        mapIndex: ti.map_index ?? -1,
        tryNumber: ti.try_number,
      },
    };
    return { target, tiId: ti.id };
  }
  const target = {
    ti: { dagId: request.dag_id, runId: request.run_id, taskId: "", mapIndex: -1, tryNumber: 0 },
  };
  return { target, tiId: "" };
}

function describeRequest(request: CallbackStartupDetails): Record<string, unknown> {
  switch (request.type) {
    case "TaskCallbackStartupDetails":
      return {
        dag_id: request.ti.dag_id,
        run_id: request.ti.run_id,
        task_id: request.ti.task_id,
        state: request.state,
      };
    case "DagCallbackStartupDetails":
      return { dag_id: request.dag_id, run_id: request.run_id, state: request.state };
    case "DeadlineCallbackStartupDetails":
      return { dag_id: request.dag_id, run_id: request.run_id, path: request.path };
  }
}

/**
 * Run the callback functions `request` asks for, one after another, awaiting each. One that throws
 * is logged with its name and the rest still run. Resolves `true` when every function ran and none
 * threw, and `false` otherwise, which makes the runtime exit non-zero. Never rejects.
 */
export async function runCallbackRequest(
  request: CallbackStartupDetails,
  bundle: Bundle,
  comm: CommChannel,
  logs: LogChannel,
  clientLogs: LogChannel,
  signal: AbortSignal,
): Promise<boolean> {
  const fields = describeRequest(request);
  let callbacks: readonly CallbackFn[];
  let context: CallbackContext;
  try {
    callbacks = selectCallbacks(request, bundle);
    context = buildCallbackContext(request, logs);
  } catch (err) {
    logs.error("Cannot run the callbacks", { ...fields, error: errorMessage(err) });
    return false;
  }
  if (callbacks.length === 0) {
    logs.info("No callback function to run", fields);
    return true;
  }
  const { target, tiId } = clientTargetOf(request);
  const client = createCallbackClient(createCoordinatorClient(comm, target, tiId, clientLogs));
  let failed = 0;
  for (const callback of callbacks) {
    if (signal.aborted) {
      logs.error("Callbacks stopped by an abort signal", fields);
      return false;
    }
    const name = callback.name || "<anonymous>";
    logs.info("Running callback", { ...fields, callback: name });
    try {
      await runInCallbackScope(client, () => callback(context));
    } catch (err) {
      failed += 1;
      logs.error("Callback failed", {
        ...fields,
        callback: name,
        error: errorMessage(err),
        stack: errorStack(err),
      });
    }
  }
  logs.info("Callbacks finished", { ...fields, count: callbacks.length, failed });
  return failed === 0;
}
