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

// Coordinator runtime entrypoint.
//
// Invoked by Airflow's coordinator subprocess path:
//
//     node my-bundle.mjs --comm=host:port --logs=host:port
//
// where `my-bundle.mjs` is a user-bundled Node script that imports the SDK,
// registers what it provides on a `Bundle` (a `TaskHandler` per Python-owned
// task, a `Dag` per natively declared one), then awaits `bundle.serve()`. Each
// handler runs inside a task scope, which is what `getContext()` and
// `getClient()` read.
//
// Lifecycle:
//   1. Parse --comm / --logs from argv
//   2. Connect both TCP sockets
//   3. Read the first frame from comm:
//        - DagFileParseRequest → respond with DagFileParsingResult, exit
//        - StartupDetails      → send TaskStarted, run task, respond Succeed or Fail, run the
//          callback functions of the state it ended in, exit
//        - Task, Dag or DeadlineCallbackStartupDetails → run the callback functions, exit
//          non-zero when one fails; no response is sent
//
import {
  createTaskAssets,
  InactiveAssetsError,
  type DeclaredAssets,
  type TaskAssetsState,
} from "./assets.js";
import { runCallbackRequest } from "./callback-runner.js";
import { createCoordinatorClient, parseFrameError } from "./client.js";
import { CommChannel } from "./comm-channel.js";
import { buildDagRun, toDate } from "./dag-run.js";
import { LogChannel } from "./log-channel.js";
import {
  AIRFLOW_METADATA_FLAG,
  AIRFLOW_METADATA_SENTINEL,
  buildBundleManifest,
} from "./manifest.js";
import {
  asMsgFromSupervisor,
  SUPERVISOR_API_VERSION,
  type RuntimeDagFileParsingResult,
  type RuntimeTaskState,
  type StartupDetails,
} from "./protocol.js";
import { createLoopSource } from "./loop-context.js";
import { getArgNames } from "../sdk/arg-names.js";
import {
  bundleDags,
  bundleDagTaskIds,
  BundleTaskKind,
  getBundleTask,
  type Bundle,
  type BundleTask,
} from "../sdk/bundle.js";
import type { BaseOperator } from "../sdk/base-operator.js";
import { finalizeDag, getDagTaskMappings, getDagTaskRecords, type Dag } from "../sdk/dag.js";
import { BaseSensor, bindSensorSettings, FunctionSensor } from "../sdk/sensor.js";
import type { PokeFunction, ResolvedSensorSettings } from "../sdk/sensor-settings.js";
import { SERIALIZATION_VERSION } from "../generated/dag-schema-fields.js";
import { computeRelativeFileloc, serializeDag, serializeDagForSupervisor } from "./serde.js";
import type { MappedTask } from "./mapped-args.js";
import { handleFailure, retrySettingsOf, type FailureHost } from "./failure.js";
import { TaskCallbacks } from "./task-callbacks.js";
import { buildTaskStarted, sendTaskStarted } from "./task-started.js";
import { outcomeOfThrown, runLifecycle, TaskOperator, type LifecycleHost } from "./lifecycle.js";
import { buildOperatorContext, runOperator } from "./operator-runner.js";
import type { OperatorContext, OperatorLifecycle, OperatorOutcome } from "../sdk/operator.js";
import { getProviderOperator } from "../sdk/operator-task.js";
import type { ProviderRegistry } from "../provider/registry.js";
import type { ProviderKwargs } from "./provider-args.js";
import { createExecutionTimeout, type ExecutionTimeout } from "./execution-timeout.js";
import type { SensorRunState, TaskContext, TaskInstance, TaskScope } from "../sdk/task.js";
import type { JsonValue } from "../sdk/client-types.js";
import { errorMessage, errorStack } from "../sdk/error-message.js";

export const ABORT_GRACE_PERIOD_MS = 30_000;
export const COORDINATOR_RESPONSE_TIMEOUT_MS = 30_000;

/** Options for `startCoordinator()`. */
export interface StartCoordinatorOptions {
  /** Comm socket address (host:port). Must be supplied together with `logsAddr`; otherwise parsed from argv. */
  commAddr?: string;
  /** Logs socket address (host:port). Must be supplied together with `commAddr`; otherwise parsed from argv. */
  logsAddr?: string;
  /** Source argv. Defaults to `process.argv`. */
  argv?: readonly string[];
  /** Ends the process after a task times out. Defaults to `process.exit`; tests replace it. */
  exitProcess?: (code: number) => never;
  /**
   * Where to find the operator of a task that no bundle declares, by the class path in its run
   * context. The provider runner sets it. Without one, such a task ends as removed.
   */
  providerRegistry?: ProviderRegistry;
}

interface ParsedArgs {
  commAddr: string;
  logsAddr: string;
}

type SignalListener = NodeJS.SignalsListener;

interface ProcessSignalSource {
  on(signal: NodeJS.Signals, listener: SignalListener): ProcessSignalSource;
  off(signal: NodeJS.Signals, listener: SignalListener): ProcessSignalSource;
}

interface RuntimeAbortOptions {
  signalSource?: ProcessSignalSource;
  exitProcess?: (code: number) => never;
}

export interface RuntimeAbort {
  readonly signal: AbortSignal;
  dispose(): void;
}

const ABORT_SIGNALS: readonly NodeJS.Signals[] = ["SIGTERM", "SIGINT"];
const ABORT_FORCE_EXIT_CODE = 1;

export function parseArgs(argv: readonly string[]): ParsedArgs {
  let commAddr: string | null = null;
  let logsAddr: string | null = null;
  for (const arg of argv) {
    if (arg.startsWith("--comm=")) {
      commAddr = arg.slice("--comm=".length);
    } else if (arg.startsWith("--logs=")) {
      logsAddr = arg.slice("--logs=".length);
    }
  }
  if (!commAddr) throw new Error("Missing --comm=host:port");
  if (!logsAddr) throw new Error("Missing --logs=host:port");
  return { commAddr, logsAddr };
}

/** Node makes stdout and stderr non-blocking and prints an uncaught error with plain writes, so
 *  whatever does not fit in the socket is dropped. On macOS the supervisor's stderr socket holds
 *  8 KiB, less than the minified line Node prints before the error, so the error itself is lost.
 *  This only runs once the task is crashing: blocking writes while it runs could deadlock with the
 *  supervisor, which sends replies with a blocking `sendall` from the loop that drains stdio. */
function blockOnStdio(): void {
  for (const stream of [process.stdout, process.stderr]) {
    (stream as { _handle?: { setBlocking?: (blocking: boolean) => void } })._handle?.setBlocking?.(
      true,
    );
  }
}

/** Only when the error will end the process: a Dag's own handler may catch it and keep running. */
function blockOnCrash(): void {
  if (
    process.listenerCount("uncaughtException") === 0 &&
    !process.hasUncaughtExceptionCaptureCallback()
  ) {
    blockOnStdio();
  }
}

/** Start the coordinator runtime, dispatching to `bundle`. Resolves when the
 *  subprocess has delivered its terminal frame and closed both sockets.
 *
 *  Internal: `bundle.serve()` is the entry point Dag authors call, so this is
 *  deliberately absent from the package `"exports"` map. Tests drive it
 *  directly to supply explicit socket addresses. */
export async function startCoordinator(
  bundle: Bundle,
  opts: StartCoordinatorOptions = {},
): Promise<void> {
  const argv = opts.argv ?? process.argv;
  if (argv.includes(AIRFLOW_METADATA_FLAG)) {
    process.stdout.write(
      `${AIRFLOW_METADATA_SENTINEL}${JSON.stringify(buildBundleManifest(bundle))}\n`,
    );
    return;
  }
  if (!process.listeners("uncaughtExceptionMonitor").includes(blockOnCrash)) {
    process.on("uncaughtExceptionMonitor", blockOnCrash);
  }
  const parsed =
    opts.commAddr && opts.logsAddr
      ? { commAddr: opts.commAddr, logsAddr: opts.logsAddr }
      : parseArgs(argv);

  let logs: LogChannel | null = null;
  let comm: CommChannel | null = null;
  let runtimeAbort: RuntimeAbort | null = null;
  let timeout: ExecutionTimeout | null = null;
  let reported = false;
  let callbackFailed = false;

  try {
    // Records emitted before the `--logs` socket connects are buffered and
    // flushed on connect; if the connect fails, close() dumps them to stderr.
    // Root logger is `ts-sdk`; subsystems use child names (`ts-sdk.runtime`,
    // `ts-sdk.comm`, `ts-sdk.client`) so structlog's ConsoleRenderer prints
    // them as a distinct `[name]` column on the supervisor side.
    logs = LogChannel.createBuffered();
    const runtimeLogs = logs.child("runtime");
    runtimeLogs.debug("Connecting log socket", { logs_addr: parsed.logsAddr });
    await logs.connect(parsed.logsAddr);
    const byDag = bundleDagTaskIds(bundle);
    runtimeLogs.info("Coordinator runtime started", {
      registered_tasks: Object.fromEntries(byDag),
      count: [...byDag.values()].reduce((total, tasks) => total + tasks.length, 0),
      // Cadwyn schema version this SDK was generated against. Logged
      // for operator visibility; not sent on the wire.
      supervisor_api_version: SUPERVISOR_API_VERSION,
    });

    const connection = await CommChannel.connect(parsed.commAddr, logs.child("comm"));
    comm = connection.channel;
    const firstFrame = connection.firstFrame;
    runtimeLogs.debug("Connected comm socket", { commAddr: parsed.commAddr });
    runtimeAbort = createRuntimeAbort(runtimeLogs);

    const body = asMsgFromSupervisor(firstFrame.body);

    if (body.type === "DagFileParseRequest") {
      runtimeLogs.info("Received Dag parse request", {
        file: body.file,
        bundle_path: body.bundle_path,
      });
      const response = handleParse(body, bundle, runtimeLogs);
      await sendSupervisorResponse(firstFrame.id, response, comm, runtimeLogs);
    } else if (body.type === "StartupDetails") {
      runtimeLogs.info("Received task startup details", {
        dag_id: body.ti.dag_id,
        task_id: body.ti.task_id,
        run_id: body.ti.run_id,
        try_number: body.ti.try_number,
        map_index: body.ti.map_index ?? -1,
        bundle: body.bundle_info.name,
      });
      timeout = createExecutionTimeout(body.ti_context, runtimeAbort.signal, (seconds) =>
        sendTimeoutToSupervisor(connection.channel, runtimeLogs, seconds),
      );
      const callbacks = new TaskCallbacks(runtimeLogs, runtimeAbort.signal);
      const response = await handleTask(
        body,
        bundle,
        comm,
        runtimeLogs,
        logs.child("client"),
        timeout,
        callbacks,
        opts.providerRegistry,
      );
      await sendSupervisorResponse(firstFrame.id, response, comm, runtimeLogs);
      reported = true;
      if (timeout.timedOut) {
        runtimeLogs.info("Exiting after the task timed out", { task_id: body.ti.task_id });
      }
      if (response.type === "SucceedTask") {
        runtimeLogs.info("Task succeeded", { task_id: body.ti.task_id });
      } else if (response.type === "DeferTask") {
        runtimeLogs.info("Task deferred", { task_id: body.ti.task_id });
      } else if (response.type === "AwaitInputTask") {
        runtimeLogs.info("Task awaiting input", { task_id: body.ti.task_id });
      }
      await callbacks.runOnEnd(response);
    } else if (
      body.type === "TaskCallbackStartupDetails" ||
      body.type === "DagCallbackStartupDetails" ||
      body.type === "DeadlineCallbackStartupDetails"
    ) {
      runtimeLogs.info("Received callback startup details", {
        type: body.type,
        dag_id: body.type === "TaskCallbackStartupDetails" ? body.ti.dag_id : body.dag_id,
        bundle: body.bundle_info.name,
      });
      callbackFailed = !(await runCallbackRequest(
        body,
        bundle,
        comm,
        runtimeLogs,
        logs.child("client"),
        runtimeAbort.signal,
      ));
    } else {
      const errMsg = `First frame must be DagFileParseRequest, StartupDetails or a callback request, got ${body.type}`;
      runtimeLogs.error("Unexpected first frame", { type: body.type });
      await sendSupervisorResponse(firstFrame.id, null, comm, runtimeLogs, {
        error: "protocol_error",
        detail: errMsg,
      });
    }
  } finally {
    runtimeAbort?.dispose();
    await comm?.close();
    await logs?.close();
    if (timeout?.timedOut) {
      // Work that ignored its signal would keep the process alive. Without a
      // reported outcome the supervisor reads exit 0 as success.
      const exitProcess = opts.exitProcess ?? process.exit;
      exitProcess(reported ? 0 : 1);
    }
    // A callback run reports through its exit code alone.
    if (callbackFailed) (opts.exitProcess ?? process.exit)(1);
  }
}

export function createRuntimeAbort(
  logs: LogChannel | null,
  opts: RuntimeAbortOptions = {},
): RuntimeAbort {
  const controller = new AbortController();
  const signalSource = opts.signalSource ?? process;
  const exitProcess = opts.exitProcess ?? ((code: number): never => process.exit(code));
  let disposed = false;
  let forceExitTimer: ReturnType<typeof setTimeout> | null = null;
  const signalListeners = new Map<NodeJS.Signals, SignalListener>();

  const handleSignal = (signal: NodeJS.Signals): void => {
    if (disposed) return;
    if (controller.signal.aborted) {
      logs?.warning("Additional abort signal received", { signal });
      return;
    }

    logs?.warning("Abort signal received", {
      signal,
      grace_period_ms: ABORT_GRACE_PERIOD_MS,
    });
    controller.abort(new Error(`Task aborted by ${signal}`));
    forceExitTimer = setTimeout(() => {
      logs?.error("Abort grace period expired; forcing process exit", {
        signal,
        grace_period_ms: ABORT_GRACE_PERIOD_MS,
      });
      exitProcess(ABORT_FORCE_EXIT_CODE);
    }, ABORT_GRACE_PERIOD_MS);
  };

  for (const signal of ABORT_SIGNALS) {
    const listener: SignalListener = () => handleSignal(signal);
    signalListeners.set(signal, listener);
    signalSource.on(signal, listener);
  }

  return {
    signal: controller.signal,
    dispose: () => {
      disposed = true;
      for (const [signal, listener] of signalListeners) {
        signalSource.off(signal, listener);
      }
      signalListeners.clear();
      if (forceExitTimer !== null) {
        clearTimeout(forceExitTimer);
        forceExitTimer = null;
      }
    },
  };
}

/**
 * Answer a parse request with the Dags this bundle declared in TypeScript.
 *
 * A Dag known only through task handlers is left out: its graph belongs to the
 * Python Dag file that declares it, and serializing it here would register a
 * second Dag with the same `dag_id` from a different `fileloc`.
 *
 * No handler body runs: a `TaskRef` is inert, so reading a Dag only walks what
 * its module already built. Reading it is also what enforces that every task
 * was called exactly once, which is why a Dag that is not fully laid out
 * surfaces here.
 *
 * A Dag that cannot be finalized or serialized becomes an import error against
 * this file, as a Python Dag file that raises does, rather than failing the
 * whole parse: one broken Dag must not take out the others a bundle serves.
 */
function handleParse(
  request: { file: string; bundle_path: string },
  bundle: Bundle,
  logs: LogChannel,
): RuntimeDagFileParsingResult {
  const fileloc = request.file;
  const relativeFileloc = computeRelativeFileloc(fileloc, request.bundle_path);
  const serializedDags: { data: Record<string, unknown> }[] = [];
  // Airflow keys an import error by the bundle-relative path and holds one row
  // per file (`DagFileProcessorManager.update_import_errors`), so every failure
  // in this bundle is reported under that one key, naming its Dag in the
  // message. An absolute path, or one with a Dag id appended, would give a row
  // the UI cannot tie back to the file, and would leave the file itself looking
  // healthy while its Dags had vanished.
  const failures: string[] = [];

  const dags = [...bundleDags(bundle).values()];
  for (const dag of dags) {
    try {
      finalizeDag(dag);
      serializedDags.push({
        data: {
          __version: SERIALIZATION_VERSION,
          dag: serializeDag(dag, fileloc, relativeFileloc),
        },
      });
    } catch (err) {
      const detail = errorMessage(err);
      logs.error("Dag could not be serialized", { dag_id: dag.dagId, detail });
      failures.push(`Dag "${dag.dagId}": ${detail}`);
    }
  }

  logs.info("Parse-mode response", {
    fileloc,
    dag_ids: dags.map((dag) => dag.dagId),
    serialized: serializedDags.length,
    import_errors: failures.length,
  });
  const result: RuntimeDagFileParsingResult = {
    type: "DagFileParsingResult",
    fileloc,
    serialized_dags: serializedDags,
  };
  if (failures.length > 0) {
    result.import_errors = { [relativeFileloc]: failures.join("\n") };
  }
  return result;
}

async function handleTask(
  details: StartupDetails,
  bundle: Bundle,
  comm: CommChannel,
  logs: LogChannel,
  clientLogs: LogChannel,
  timeout: ExecutionTimeout,
  callbacks: TaskCallbacks,
  registry?: ProviderRegistry,
): Promise<OperatorOutcome> {
  const ti = details.ti;
  // What ends a failed task. The task's retry policy needs its context, so a failure before that
  // exists takes the standard logic.
  let failureHost: FailureHost = { details, logs };
  // How a task ends as a failure: log the reason, then report what its retry policy decides. Each
  // operator gets this, and the catches below use it for any error reading the Dag or an operator
  // throws.
  const fail: OperatorContext["fail"] = (error, options) => {
    const { logEvent = "Task failed", logFields, ...ending } = options ?? {};
    const thrown = typeof error === "string" ? new Error(error) : error;
    logs.error(logEvent, {
      ...logFields,
      task_id: ti.task_id,
      error: errorMessage(thrown),
      ...(typeof error !== "string" && { stack: errorStack(thrown) }),
    });
    return handleFailure(failureHost, thrown, ending);
  };
  let task: BundleTask | ProvidedOperator | undefined;
  try {
    task = getBundleTask(bundle, ti.dag_id, ti.task_id);
  } catch (err) {
    return fail(err);
  }

  if (!task) {
    if (registry === undefined) {
      logs.warning("No handler registered for task", {
        dag_id: ti.dag_id,
        task_id: ti.task_id,
        available: Object.fromEntries(bundleDagTaskIds(bundle)),
      });
      // A missing handler means this bundle cannot run the task, so retrying the
      // same bundle/configuration mismatch would not help.
      const response: RuntimeTaskState = {
        type: "TaskState",
        state: "removed",
        end_date: new Date().toISOString(),
      };
      return response;
    }
    // The provider runner has no bundle, so a provider's operator is all it can run. Neither a
    // missing package nor a Dag written for another operator version is fixed by a retry.
    try {
      task = await findProvidedOperator(details, registry);
    } catch (err) {
      return fail(err, { retry: false });
    }
  }

  let ctx: TaskContext;
  let assets: TaskAssetsState;
  try {
    assets = createTaskAssets(details, declaredAssets(task.dag, ti.task_id));
    ctx = buildContext(details, timeout.signal, logs, assets);
  } catch (err) {
    return fail(err);
  }
  const client = createCoordinatorClient(comm, ctx, ti.id, clientLogs, {
    returnsDagResult: details.ti_context.returns_dag_result === true,
    assets,
  });
  assets.connect(client);
  if (task.dag !== undefined) {
    callbacks.arm({ dag: task.dag, ctx, client });
    await sendTaskStarted(comm, logs, buildTaskStarted(task.dag, ti.task_id, assets));
  }
  const settings = retrySettingsOf(task.dag, ti.task_id);
  failureHost = { details, logs, ctx, client, ...(settings && { settings }) };
  const loop = details.ti_context.loop;
  const sensor: SensorRunState = {
    rescheduleCount: ctx.ti.taskRescheduleCount,
    firstRescheduleStart: toDate(details.ti_context.first_task_reschedule_start_date, logs),
    fetchFirstRescheduleStart: () => client.getTaskRescheduleStartDate(),
  };
  const scope: TaskScope = {
    ctx,
    client,
    sensor,
    logs,
    ...(loop != null && { loop: createLoopSource(loop, client) }),
  };
  const doXcomPush = pushesReturnValue(task.dag, ti.task_id);
  const mapped = mappedInstanceOf(task.dag, details);
  const host: LifecycleHost = {
    details,
    scope,
    client,
    logs,
    timeout,
    doXcomPush,
    assets,
    failure: failureHost,
    ...(mapped && { mapped }),
  };
  try {
    await assets.prepare();
  } catch (err) {
    if (err instanceof InactiveAssetsError) {
      // Python fails this without a retry, since the asset stays inactive.
      return fail(err, { retry: false, logEvent: "Task has inactive assets" });
    }
    return outcomeOfThrown(failureHost, err);
  }
  await callbacks.runOnExecute();
  if (task.kind === BundleTaskKind.HANDLER) {
    // A sensor's function is its poke, which the poke loop of `FunctionSensor` calls.
    const operator = task.sensor
      ? sensorOperator(new FunctionSensor(task.fn as PokeFunction<never, unknown>), task.sensor)
      : new TaskOperator(task.fn);
    return runLifecycle(host, operator, { argNames: getArgNames(task.fn) });
  }

  try {
    switch (task.kind) {
      case PROVIDED_OPERATOR:
        return await runLifecycle(host, task.lifecycle.create(), {
          params: task.lifecycle.params,
          templateFields: task.lifecycle.templateFields,
          provider: task.provider,
        });
      case BundleTaskKind.OPERATOR: {
        // A task an operator class backs times only its `execute`, so the lifecycle owns the timeout.
        const { lifecycle } = task.operator;
        if (lifecycle) {
          const provider = providerKwargs(details, task.operator.taskType, mapped);
          return await runLifecycle(host, sensorOperator(lifecycle.create(), task.sensor), {
            params: lifecycle.params,
            templateFields: lifecycle.templateFields,
            ...(provider && { provider }),
          });
        }
        return await timeout.run(() =>
          runOperator(
            task.operator,
            buildOperatorContext({
              details,
              dag: task.dag,
              ctx,
              client,
              logs,
              fail,
              scope,
              doXcomPush,
              assets,
            }),
          ),
        );
      }
    }
  } catch (err) {
    return outcomeOfThrown(failureHost, err);
  }
}

const PROVIDED_OPERATOR = "provided-operator";

/** A task that no bundle declares, run by the operator a provider registered for its class path. */
interface ProvidedOperator {
  readonly kind: typeof PROVIDED_OPERATOR;
  readonly dag?: undefined;
  readonly lifecycle: OperatorLifecycle;
  readonly provider: ProviderKwargs;
}

/**
 * The operator the task's run context names, looked up by class path. It fails when the run context
 * names none, or when no provider registers one that TypeScript implements.
 */
async function findProvidedOperator(
  details: StartupDetails,
  registry: ProviderRegistry,
): Promise<ProvidedOperator> {
  const { dag_id: dagId, task_id: taskId } = details.ti;
  const named = details.ti_context.provider_operator;
  if (named == null) {
    throw new Error(
      `Task ${taskId} of Dag ${dagId} has no handler in a bundle and no provider operator in its run context`,
    );
  }
  const declared = getProviderOperator(await registry.operator(named.classpath));
  if (declared?.lifecycle === undefined) {
    throw new Error(
      `Operator ${named.classpath} is registered by a provider, but without a TypeScript class ` +
        "to run: the provider only binds an operator that Python implements",
    );
  }
  return {
    kind: PROVIDED_OPERATOR,
    lifecycle: declared.lifecycle,
    provider: { className: declared.className, kwargs: named.kwargs },
  };
}

/**
 * The arguments of an operator class a Dag definition declared, as the run context names them in
 * Python's terms, so a `Date` and every other argument bind as they do for a provider's operator.
 * None for a mapped instance, which the sidecar resolves, and for a server that sends none.
 */
function providerKwargs(
  details: StartupDetails,
  className: string | undefined,
  mapped: MappedTask | undefined,
): ProviderKwargs | undefined {
  const named = details.ti_context.provider_operator;
  if (named == null || mapped !== undefined || className === undefined) return undefined;
  return { className, kwargs: named.kwargs };
}

/** Give a sensor the settings its Dag resolved, which win over its own `settings()`. */
function sensorOperator<T extends BaseOperator<never, unknown>>(
  operator: T,
  settings: ResolvedSensorSettings | undefined,
): T {
  if (settings !== undefined && operator instanceof BaseSensor) {
    bindSensorSettings(operator, settings);
  }
  return operator;
}

/**
 * What a mapped instance of a Dag definition's task needs to have its arguments resolved: the
 * supervisor stores them as `param` and `kwargs` bindings, which its Python sidecar resolves from
 * this Dag. None for any other task, including a Python Dag's, whose bindings arrive resolved.
 */
function mappedInstanceOf(dag: Dag | undefined, details: StartupDetails): MappedTask | undefined {
  if (dag === undefined || (details.ti.map_index ?? -1) < 0) return undefined;
  if ((details.ti_context.arg_bindings ?? []).length === 0) return undefined;
  let serialized: ReturnType<typeof serializeDagForSupervisor> | undefined;
  return {
    serializedDag: () => (serialized ??= serializeDagForSupervisor(dag, details.dag_rel_path)),
    record: getDagTaskMappings(dag).get(details.ti.task_id),
  };
}

/**
 * What task `taskId` of `dag` declares, for a run whose context lists no assets. None for a task
 * of a Python Dag, whose assets only the run context knows.
 */
function declaredAssets(dag: Dag | undefined, taskId: string): DeclaredAssets | undefined {
  if (dag === undefined) return undefined;
  const spec = getDagTaskRecords(dag).get(taskId)?.spec;
  return { inlets: spec?.inlets ?? [], outlets: spec?.outlets ?? [], schedule: dag.spec.schedule };
}

/**
 * Whether task `taskId` pushes its return value, as its `doXcomPush` says. Always for a Python Dag's
 * task, whose options this bundle does not hold.
 */
function pushesReturnValue(dag: Dag | undefined, taskId: string): boolean {
  return dag === undefined || (getDagTaskRecords(dag).get(taskId)?.spec.doXcomPush ?? true);
}

/**
 * Tell the supervisor the task's timeout now, so its own deadline counts from the
 * same moment as the runtime's. Resolves `false` if the message is rejected or
 * cannot be sent, as the supervisor then has no deadline for this task.
 */
async function sendTimeoutToSupervisor(
  comm: CommChannel,
  logs: LogChannel,
  timeoutSeconds: number,
): Promise<boolean> {
  try {
    const err = parseFrameError(
      await comm.request({ type: "SetExecutionTimeout", timeout_seconds: timeoutSeconds }),
    );
    if (err) {
      logs.warning("Supervisor did not take SetExecutionTimeout", { error: err.code });
      return false;
    }
    return true;
  } catch (err) {
    logs.warning("Could not send SetExecutionTimeout", {
      error: errorMessage(err),
    });
    return false;
  }
}

async function sendSupervisorResponse(
  id: number,
  body: unknown,
  comm: CommChannel,
  logs: LogChannel,
  error?: unknown,
): Promise<void> {
  try {
    await comm.sendResponse(id, body, error, { timeoutMs: COORDINATOR_RESPONSE_TIMEOUT_MS });
  } catch (err) {
    logs.error("Failed to send response to supervisor", {
      response_type: responseType(body),
      error: errorMessage(err),
    });
    throw err;
  }
}

function responseType(body: unknown): string {
  if (body && typeof body === "object" && "type" in body) {
    const type = (body as { type?: unknown }).type;
    if (typeof type === "string") return type;
  }
  return "unknown";
}

/**
 * The param values the supervisor resolved. A param still marked `required` was not resolved, which
 * only an older supervisor leaves, so the task fails instead of running without a value it needs.
 */
function readParams(params: StartupDetails["ti_context"]["params"]): TaskInstance["params"] {
  const values: Record<string, JsonValue> = {};
  for (const [name, param] of Object.entries(params ?? {})) {
    if (param.required) {
      throw new Error(
        `Param "${name}" has no value: the supervisor did not resolve the params of this task, ` +
          "so it is older than this SDK needs",
      );
    }
    values[name] = (param.value ?? null) as JsonValue;
  }
  return Object.freeze(values);
}

/** Internal: build the read-only context a handler reads through `getContext()`. */
export function buildContext(
  details: StartupDetails,
  signal: AbortSignal,
  logs: LogChannel,
  assets: TaskAssetsState = createTaskAssets(details),
): TaskContext {
  const { ti_context: tiContext } = details;
  const dagRun = buildDagRun(tiContext.dag_run, logs);
  const ti: TaskInstance = Object.freeze({
    taskId: details.ti.task_id,
    mapIndex: details.ti.map_index ?? -1,
    expandedTiCount: tiContext.expanded_ti_count ?? null,
    tryNumber: details.ti.try_number,
    taskRescheduleCount: tiContext.task_reschedule_count ?? 0,
    maxTries: tiContext.max_tries,
    startDate: toDate(details.start_date, logs) ?? new Date(),
    dagRun,
    params: readParams(tiContext.params),
    get dagId() {
      return dagRun.dagId;
    },
    get runId() {
      return dagRun.runId;
    },
  });
  const ctx: TaskContext = {
    ti,
    dagRun,
    signal,
    outletEvents: (asset) => assets.outletEvents(asset),
    triggeringAssetEvents: (asset) => assets.triggeringAssetEvents(asset),
  };
  return Object.freeze(ctx);
}
