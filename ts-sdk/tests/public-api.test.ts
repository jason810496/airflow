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

import { afterEach, describe, expect, expectTypeOf, it, vi } from "vitest";
import { loadProviderRegistry } from "../src/coordinator/index.js";
import { AIRFLOW_METADATA_FLAG } from "../src/coordinator/manifest.js";
import type { DagRunType as SupervisorDagRunType } from "../src/generated/supervisor.js";
import type { JsonCompatible } from "../src/sdk/client-types.js";
import type {
  AccessControl,
  ArgNameMap,
  Callback,
  CallbackContext,
  CallbackFn,
  Callbacks,
  CallbackTaskInstance,
  ChainPolicy,
  DeadlineAlert,
  DeadlineInfo,
  DeadlineReference,
  ErrorClass,
  NoRetryPolicy,
  PythonAsyncCallbackRef,
  PythonCallbackRef,
  PythonRetryPolicyRef,
  RetryContext,
  RetryPolicyFn,
  RulesPolicy,
  AssetCondition,
  AssetEvent,
  AssetExpression,
  AssetExtra,
  AssetLike,
  AssetRef,
  AssetStateStore,
  ConnectionResult,
  DagRun,
  DagRunType,
  DagSpec,
  ExecutorConfig,
  FileInfo,
  FileSystem,
  GetXComOpts,
  HookClass,
  InletEventAccessor,
  InletEventFilter,
  InletEventQueryParams,
  JsonObject,
  JsonValue,
  LoopContext,
  LoopDecision,
  LoopOptions,
  LoopRef,
  MappedTaskRef,
  Node,
  ObjectStoragePathEnvelope,
  ObjectStoragePathOptions,
  OperatorTask,
  OutletEventAccessor,
  OwnerLinks,
  Param,
  Params,
  PartitionMapper,
  PokeFunction,
  PokeResult,
  PreviousSuccessfulDagRun,
  AnyProviderOperator,
  ProviderInfo,
  ProviderOperator,
  ProviderOperatorMeta,
  PythonKwargs,
  PythonValue,
  ResumableJob,
  ResumableOptions,
  SensorOptions,
  SensorSettings,
  SetXComOpts,
  StorageBackend,
  StorageEnv,
  StorageErrorCode,
  TaskClient,
  Registerable,
  TaskContext,
  TaskFactory,
  TaskFunction,
  TaskGroupOptions,
  TaskGroupRef,
  TaskInput,
  TaskInputs,
  TaskInstance,
  TaskOptions,
  TaskRef,
  TaskSpec,
  TaskStateStore,
  TaskStateStoreSetOpts,
  Timedelta,
  TimedeltaParts,
  TriggeringAssetEvent,
  Timetable,
  TriggerRef,
  TriggerRule,
  WaitPolicy,
  WeightRule,
  Window,
  XComSequence,
} from "../src/index.js";
import * as sdk from "../src/index.js";
import {
  Asset,
  AssetAlias,
  AssetWatcher,
  BaseOperator,
  BaseSensor,
  Bundle,
  CallbackClientError,
  ConnectionNotFoundError,
  Dag,
  defineProviderOperator,
  executeResumable,
  FailTaskError,
  getClient,
  getContext,
  getLoop,
  getParams,
  Hook,
  isTriggerRule,
  isWeightRule,
  Label,
  NEVER_EXPIRE,
  NoStorageBackendError,
  ObjectStoragePath,
  registerProvider,
  registerStorageBackend,
  RetryDecision,
  RetryPolicy,
  RetryRule,
  SensorTimeoutError,
  SkipError,
  StorageError,
  StorageNotFoundError,
  SUPERVISOR_API_VERSION,
  TaskHandler,
  TaskTimeoutError,
  timedelta,
  VariableNotFoundError,
  withArgNames,
} from "../src/index.js";

interface RouteDelay {
  routeId: string;
  minutes: number;
}

describe("public API", () => {
  it("exports the Dag authoring surface", async () => {
    const dag = new Dag("public_api_dag");
    const upstreamTask = dag.task("public_api_task", async () => undefined);
    const downstreamTask = dag.task(
      "public_api_downstream",
      async (_: { upstream: undefined }) => undefined,
    );
    const upstream = upstreamTask();
    const downstream = downstreamTask({ upstream });
    expect(upstream).toMatchObject({ dagId: "public_api_dag", taskId: "public_api_task" });
    expect(downstream).toMatchObject({
      dagId: "public_api_dag",
      taskId: "public_api_downstream",
    });
    expect(dag.taskIds).toEqual(["public_api_task", "public_api_downstream"]);
    expect(() => upstream.before(Label.of("rows").on(downstream))).not.toThrow();
    expectTypeOf<keyof Label>().toEqualTypeOf<"on">();
    const rejectsLabelWithoutNode = () => {
      // @ts-expect-error a label needs on() to name the node that its edge connects to.
      upstream.before(Label.of("rows"));
    };
    void rejectsLabelWithoutNode;
    // serve() hands the bundle to the runtime, which needs the supervisor's
    // socket addresses that Airflow puts on argv.
    await expect(new Bundle(dag).serve()).rejects.toThrow("Missing --comm");
  });

  it("exports guards that narrow a rule only known at run time", () => {
    const triggerRule: unknown = "one_failed";
    const weightRule: unknown = "upstream";
    if (!isTriggerRule(triggerRule) || !isWeightRule(weightRule)) throw new Error("not a rule");
    expectTypeOf(triggerRule).toEqualTypeOf<TriggerRule>();
    expectTypeOf(weightRule).toEqualTypeOf<WeightRule>();
    const dag = new Dag("public_api_rules");
    dag.task("t", async () => undefined, { triggerRule, weightRule });
    expect(dag.taskIds).toEqual(["t"]);
  });

  it.each([
    ["isTriggerRule", "one_succes", isTriggerRule],
    ["isTriggerRule", "upstream", isTriggerRule],
    ["isTriggerRule", 1, isTriggerRule],
    ["isWeightRule", "upward", isWeightRule],
    ["isWeightRule", "all_success", isWeightRule],
    ["isWeightRule", 1, isWeightRule],
  ])("%s rejects %j", (_name, value, guard) => {
    expect(guard(value)).toBe(false);
  });

  // A detached `const { serve } = bundle` must say so here rather than fail
  // deep in the runtime. The guard runs before the already-served latch, so
  // this holds however many bundles earlier tests in this file served.
  it.each([
    ["a bare Dag", new Dag("not_a_bundle_dag")],
    ["a plain object", { register: () => {} }],
    ["null", null],
    ["undefined, as a detached serve receives", undefined],
  ])("rejects %s as the receiver of serve()", async (_label, value) => {
    const detached = Bundle.prototype.serve;
    await expect(detached.call(value as unknown as Bundle)).rejects.toThrow(
      /bundle\.serve\(\) must be called on a Bundle/,
    );
  });

  it("names the duplicate-copy cause for a bundle built by another copy", async () => {
    // Stands in for a bundle from a second resolved copy: same brand, other
    // class. It still cannot be served, so the point is only that it says why.
    const foreign = {};
    Object.defineProperty(foreign, Symbol.for("airflow.ts-sdk.Bundle"), { value: true });
    const detached = Bundle.prototype.serve;
    await expect(detached.call(foreign as unknown as Bundle)).rejects.toThrow(
      /different copy of @apache-airflow\/ts-sdk/,
    );
  });

  describe("the one-shot serve latch", () => {
    // Global by design, so it outlives the test that trips it.
    afterEach(() => {
      delete (globalThis as unknown as Record<symbol, unknown>)[
        Symbol.for("airflow.ts-sdk.served")
      ];
    });

    it("rejects a second call once a serve has completed", async () => {
      const argv = process.argv;
      // The one path that completes without sockets.
      process.argv = [...argv, AIRFLOW_METADATA_FLAG];
      vi.spyOn(process.stdout, "write").mockReturnValue(true);
      try {
        await new Bundle(new Dag("served_dag")).serve();
        await expect(new Bundle(new Dag("second_call_dag")).serve()).rejects.toThrow(
          /bundle\.serve\(\) was already called/,
        );
      } finally {
        process.argv = argv;
        vi.restoreAllMocks();
      }
    });

    it("releases the latch when a serve fails, so the call can be retried", async () => {
      await expect(new Bundle(new Dag("first_try")).serve()).rejects.toThrow("Missing --comm");
      // The retry reports why it actually failed, not "already called".
      await expect(new Bundle(new Dag("second_try")).serve()).rejects.toThrow("Missing --comm");
    });
  });

  it("exports Bundle as the thing that holds what a bundle provides and serves it", () => {
    const dag = new Dag("bundle_api_dag");
    const handler = async () => "hello";
    dag.task("extract", handler);
    // Registering starts nothing, so a test can dispatch through a bundle
    // exactly as the runtime does, with no sockets in scope.
    const bundle = new Bundle(dag);
    expect(bundle.getTaskHandler("bundle_api_dag", "extract")).toBe(handler);
    bundle.register(new Dag("late_dag"));
    expect(bundle.getTaskHandler("late_dag", "extract")).toBeUndefined();
  });

  it("keeps bundle enumeration out of the public surface", () => {
    const bundle = new Bundle();
    for (const name of ["listTasks", "listDags"]) {
      expect(name in bundle).toBe(false);
    }
    expectTypeOf<keyof Bundle>().toEqualTypeOf<"register" | "serve" | "getTaskHandler">();
  });

  it("leaves the human-in-the-loop factories to the hitl subpath", () => {
    for (const name of ["approval", "hitl", "humanInput"]) {
      expect(name in sdk).toBe(false);
    }
  });

  it("does not export the removed registerTask surface or the coordinator itself", () => {
    for (const name of [
      "registerTask",
      "listRegisteredTasks",
      "registerDags",
      "defaultRegistry",
      "startCoordinator",
    ]) {
      expect(name in sdk).toBe(false);
    }
    expectTypeOf<typeof sdk>().not.toHaveProperty("registerTask");
    expectTypeOf<typeof sdk>().not.toHaveProperty("listRegisteredTasks");
    expectTypeOf<typeof sdk>().not.toHaveProperty("registerDags");
    // The runtime reads the registry it is handed, so there is no process-wide
    // registry for a Dag constructor to write into.
    expectTypeOf<typeof sdk>().not.toHaveProperty("defaultRegistry");
    expectTypeOf<typeof sdk>().not.toHaveProperty("startCoordinator");
  });

  it("exports TaskHandler as the mixed-language authoring surface", () => {
    const transform = async () => "transformed";
    const bundle = new Bundle(new TaskHandler("py_etl", "transform", transform));

    expect(bundle.getTaskHandler("py_etl", "transform")).toBe(transform);
    // Identity and a body, and no more: no schedule, no task order, no dag_id
    // of its own to declare.
    expectTypeOf<keyof TaskHandler>().toEqualTypeOf<"dagId" | "taskId">();
    expectTypeOf<TaskHandler["dagId"]>().toEqualTypeOf<string>();
    expectTypeOf<TaskHandler["taskId"]>().toEqualTypeOf<string>();

    // The handler's own parameter type is inferred, so a typed handler needs
    // no type argument written out at the registration site.
    const typed = new TaskHandler(
      "py_etl",
      "report",
      async ({ regionCode }: { regionCode: string }) => regionCode.toUpperCase(),
    );
    expectTypeOf(typed).toEqualTypeOf<TaskHandler<{ regionCode: string }, string>>();
  });

  it("does not let a task handler be wired the way a native task is", () => {
    // The guarantee an earlier draft's separate MixedLangDag class existed to
    // provide: a handler has no factory to call, so calling one is a compile
    // error rather than a runtime throw.
    const rejectsFactoryMisuse = () => {
      const handler = new TaskHandler("py_etl", "transform", async () => undefined);
      // @ts-expect-error a task handler is a value, not a callable task factory.
      handler();
      // @ts-expect-error dagId and taskId are positional, not an options object.
      new TaskHandler({ dagId: "py_etl", taskId: "transform" }, async () => undefined);
      // @ts-expect-error the task_id is always written out, never derived.
      new TaskHandler("py_etl", async () => undefined);
      // @ts-expect-error a handler does not expose the function it carries.
      void handler.handler;
    };
    void rejectsFactoryMisuse;
  });

  it("exports BaseOperator and defineProviderOperator for a task written as a class", () => {
    interface ScaleArgs {
      readonly base: number;
      readonly factor: number;
    }
    class Scale extends BaseOperator<ScaleArgs, number> {
      execute({ base, factor }: ScaleArgs): number {
        return base * factor;
      }
    }
    const meta: ProviderOperatorMeta<ScaleArgs> = {
      module: "my_company.operators",
      className: "ScaleOperator",
      params: { base: { name: "base", required: true }, factor: { name: "factor" } },
    };
    const ScaleOperator = defineProviderOperator<ScaleArgs, number>(meta, Scale);

    // The call takes the arguments, and the factory dag.task returns takes none.
    expectTypeOf(ScaleOperator).toEqualTypeOf<ProviderOperator<ScaleArgs, number>>();
    expectTypeOf<ReturnType<typeof ScaleOperator>>().toEqualTypeOf<OperatorTask<number>>();
    const dag = new Dag("operator_api_dag");
    const scaled = dag.task("scale", ScaleOperator({ base: 3, factor: 7 }))();
    expectTypeOf(scaled).toEqualTypeOf<TaskRef<number>>();
    expect(dag.taskIds).toEqual(["scale"]);
    // Only execute is required, and the hooks take the arguments alone.
    expectTypeOf<BaseOperator<ScaleArgs, number>["preExecute"]>().toEqualTypeOf<
      ((args: ScaleArgs) => void | Promise<void>) | undefined
    >();
    expectTypeOf<BaseOperator<ScaleArgs, number>["postExecute"]>().toEqualTypeOf<
      ((args: ScaleArgs) => void | Promise<void>) | undefined
    >();
  });

  it("binds an operator that Python implements when defineProviderOperator is given no class", () => {
    interface ListArgs {
      readonly bucket: string;
      readonly since?: Date;
    }
    const ListOperator = defineProviderOperator<ListArgs, string[]>({
      module: "airflow.providers.amazon.aws.operators.s3",
      className: "S3ListOperator",
      params: {
        bucket: { name: "bucket", required: true },
        since: { name: "since", format: "date-time" },
      },
      templateFields: ["bucket"],
      isSensor: false,
    });

    expectTypeOf(ListOperator).toEqualTypeOf<ProviderOperator<ListArgs, string[]>>();
    const dag = new Dag("python_operator_api_dag");
    const listed = dag.task("list", ListOperator({ bucket: "reports", since: new Date(0) }))();
    expectTypeOf(listed).toEqualTypeOf<TaskRef<string[]>>();
    expect(dag.taskIds).toEqual(["list"]);
  });

  it("exports Hook and registerProvider for a provider package, and keeps the registry internal", async () => {
    class S3Hook extends Hook<string> {
      static override readonly connTypes = ["aws"];

      constructor(connId = "aws_default") {
        super(connId);
      }

      async getConn(): Promise<string> {
        return (await this.getConnection()).login ?? "";
      }
    }
    const S3List = defineProviderOperator<{ bucket: string }, string[]>({
      module: "airflow.providers.ts.amazon.operators.s3",
      className: "S3ListOperator",
      params: { bucket: { name: "bucket", required: true } },
    });
    const info: ProviderInfo = {
      provider: "ts.public_api",
      pythonPackage: "apache-airflow-providers-ts-public-api",
      operators: {
        "airflow.providers.ts.amazon.operators.s3.S3ListOperator": async () => S3List,
      },
      hooks: { aws: async () => S3Hook },
    };

    registerProvider(info);

    try {
      expectTypeOf(S3Hook).toExtend<HookClass>();
      expectTypeOf(S3List).toExtend<AnyProviderOperator>();
      expectTypeOf<Extract<keyof Hook<string>, string>>().toEqualTypeOf<"connId" | "getConn">();
      expectTypeOf<typeof sdk>().not.toHaveProperty("loadProviderRegistry");
      expect("loadProviderRegistry" in sdk).toBe(false);
      const registry = await loadProviderRegistry([]);
      expect(registry.list()).toEqual([info]);
      await expect(registry.hook("aws")).resolves.toBe(S3Hook);
    } finally {
      delete (globalThis as unknown as Record<symbol, unknown>)[
        Symbol.for("airflow.ts-sdk.provider-registry")
      ];
    }
  });

  it("exports BaseSensor with the poke result and the sensor settings", () => {
    class ReportReady extends BaseSensor<{ path: string }, string> {
      override settings(): SensorSettings {
        return { mode: "reschedule", pokeInterval: 300, timeout: 6 * 3600 };
      }

      poke({ path }: { path: string }): PokeResult<string> {
        return path === "" ? false : { done: true, value: path };
      }
    }
    const sensor = new ReportReady();

    // A sensor is an operator, and its poke takes the arguments alone.
    expect(sensor).toBeInstanceOf(BaseOperator);
    expect(sensor.settings()).toEqual({ mode: "reschedule", pokeInterval: 300, timeout: 21600 });
    expect(sensor.poke({ path: "/r" })).toEqual({ done: true, value: "/r" });
    expectTypeOf<BaseSensor<{ path: string }, string>["poke"]>().toEqualTypeOf<
      (args: { path: string }) => PokeResult<string> | Promise<PokeResult<string>>
    >();
    expectTypeOf<BaseSensor<{ path: string }, string>["execute"]>().toEqualTypeOf<
      (args: { path: string }) => Promise<string | undefined>
    >();
    expectTypeOf<PokeResult<number>>().toEqualTypeOf<
      boolean | { readonly done: boolean; readonly value?: number }
    >();
    expectTypeOf<PokeFunction<{ n: number }, string>>().toEqualTypeOf<
      (args: { n: number }) => PokeResult<string> | Promise<PokeResult<string>>
    >();
    expectTypeOf<SensorSettings["mode"]>().toEqualTypeOf<"poke" | "reschedule" | undefined>();
    expectTypeOf<SensorOptions>().toMatchTypeOf<SensorSettings & TaskOptions>();
    const rejectsUnknownMode = () => {
      // @ts-expect-error a mode is poke or reschedule.
      const bad: SensorSettings = { mode: "defer" };
      void bad;
    };
    void rejectsUnknownMode;
  });

  it("declares a sensor with dag.sensor, a group's sensor and TaskHandler.sensor", () => {
    const poke = async (): Promise<PokeResult<string>> => false;
    const dag = new Dag("sensor_api_dag");
    const group = dag.taskGroup("checks");

    // The factory returns the poke value, or undefined while the sensor has none.
    expectTypeOf(dag.sensor("wait", poke, { mode: "reschedule", retries: 1 })).toEqualTypeOf<
      TaskFactory<void, string | undefined>
    >();
    expectTypeOf(group.sensor("wait", poke, { pokeInterval: 5 })).toEqualTypeOf<
      TaskFactory<void, string | undefined>
    >();
    expectTypeOf(TaskHandler.sensor("py_dag", "wait", poke, { timeout: 60 })).toEqualTypeOf<
      TaskHandler<void, string | undefined>
    >();
    // The settings of a sensor are options of a sensor, and of no other task.
    const rejectedByTypes = () => {
      // @ts-expect-error a task function takes no sensor settings.
      dag.task("plain", async () => 1, { pokeInterval: 5 });
      // @ts-expect-error a mode is poke or reschedule.
      dag.sensor("bad_mode", poke, { mode: "defer" });
      // A stub sensor takes the settings alone, and the Python Dag keeps the task's options.
      // @ts-expect-error retries belong to the Python Dag.
      TaskHandler.sensor("py_dag", "wait", poke, { retries: 1 });
    };
    void rejectedByTypes;
  });

  it("exports withArgNames for a name the Python side never used", () => {
    interface ReportArgs {
      label: string;
      threshold: number;
    }
    const report = withArgNames({ label: "run_label" }, async ({ label }: ReportArgs) => label);

    // Wrapping keeps the handler's own type, so the result registers like any
    // other handler and nothing at the registration site has to change.
    expectTypeOf(report).toEqualTypeOf<TaskFunction<ReportArgs, string>>();
    expect(
      new Bundle(new TaskHandler("etl", "report", report)).getTaskHandler("etl", "report"),
    ).toBe(report);
    expectTypeOf<ArgNameMap<ReportArgs>>().toEqualTypeOf<{
      readonly label?: string;
      readonly threshold?: string;
    }>();

    const rejectsUnknownKeys = () => {
      // @ts-expect-error "labl" is not a parameter of ReportArgs; "label" is.
      withArgNames({ labl: "run_label" }, async ({ label }: ReportArgs) => label);
    };
    void rejectsUnknownKeys;
    // Reading the renames back is the runtime's business, not an author's.
    expectTypeOf<typeof sdk>().not.toHaveProperty("getArgNames");
    expect("getArgNames" in sdk).toBe(false);
  });

  describe("the task-handler getters", () => {
    it("throw outside a handler, naming the accessor", () => {
      // The full scope behaviour is covered in tests/sdk/task-scope.test.ts;
      // this pins that both reach the package root and say what went wrong.
      expect(() => getContext()).toThrow(/^getContext\(\) is only available inside a task handler/);
      expect(() => getClient()).toThrow(/^getClient\(\) is only available inside a task handler/);
      expect(() => getParams()).toThrow(/^getParams\(\) is only available inside a task handler/);
    });

    it("are the only way a handler reaches the runtime", () => {
      // A handler is a plain function of its own data: the parameter carries
      // the Dag's arguments and nothing else, and the scope is not something
      // an author installs.
      expectTypeOf<TaskFunction>().toEqualTypeOf<(args: void) => unknown | Promise<unknown>>();
      expectTypeOf<TaskFunction<{ regionCode: string }, number>>().toEqualTypeOf<
        (args: { regionCode: string }) => number | Promise<number>
      >();
      expectTypeOf<typeof getContext>().toEqualTypeOf<
        <TConf = Readonly<Record<string, JsonValue>>>() => TaskContext<TConf>
      >();
      expectTypeOf<typeof getClient>().toEqualTypeOf<() => TaskClient>();
      expectTypeOf<typeof getParams>().toEqualTypeOf<
        <TParams extends object = Readonly<Record<string, JsonValue>>>() => TParams
      >();
      for (const name of ["TaskHandlerArgs", "runInTaskScope", "TaskScope"]) {
        expect(name in sdk).toBe(false);
      }
      expectTypeOf<typeof sdk>().not.toHaveProperty("runInTaskScope");
    });
  });

  it("exports the task loop surface of ADR-0003", async () => {
    await expect(getLoop()).rejects.toThrow(/^getLoop\(\) is only available inside a task handler/);
    expectTypeOf<typeof getLoop>().toEqualTypeOf<() => Promise<LoopContext>>();
    expectTypeOf<LoopDecision>().toEqualTypeOf<{
      readonly stop: boolean;
      readonly reason?: string;
    }>();
    expectTypeOf<LoopOptions>().toMatchTypeOf<TaskSpec>();
    expectTypeOf<LoopOptions["maxIterations"]>().toEqualTypeOf<number>();
    expectTypeOf<LoopRef>().toMatchTypeOf<Node>();
    expectTypeOf<Extract<keyof LoopContext, string>>().toEqualTypeOf<
      "index" | "maxIterations" | "getPrevious"
    >();
    expectTypeOf<Extract<keyof XComSequence<number>, string>>().toEqualTypeOf<
      "length" | "at" | "slice"
    >();

    type Metrics = { error: number };
    const dag = new Dag("public_api_loop");
    const refine = dag.taskGroup("refine");
    const evaluated = refine.task("evaluate", async (): Promise<Metrics> => ({ error: 0 }))();
    const loop = refine.loop(
      async ({ result }: { result: Metrics }) => ({ stop: result.error < 1 }),
      { result: evaluated },
      { maxIterations: 3 },
    );
    // Inside the loop the reference reads one iteration's value; outside, the loop's all() reads
    // every one.
    expectTypeOf(evaluated).toEqualTypeOf<TaskRef<Metrics>>();
    expectTypeOf(loop.all(evaluated)).toEqualTypeOf<TaskRef<XComSequence<Metrics>>>();
    dag.task(
      "report",
      async (_: { history: XComSequence<Metrics> }) => undefined,
    )({
      history: loop.all(evaluated),
    });
    expect(loop).toMatchObject({ dagId: "public_api_loop", groupId: "refine" });
    expectTypeOf<LoopRef["before"]>().toEqualTypeOf<(...downstream: readonly Node[]) => LoopRef>();
  });

  it("exports the resumable job helper of ADR-0014", async () => {
    const submitJob = vi.fn(async () => "job-1");
    const job: ResumableJob<string, void> = {
      submitJob,
      getJobStatus: async () => "RUNNING",
      isJobActive: () => true,
      isJobSucceeded: () => false,
      pollUntilComplete: async () => undefined,
      getJobResult: async () => undefined,
    };
    // The job ID lives in the task state store, so a task scope has to be in place.
    await expect(executeResumable(job)).rejects.toThrow(
      /^getClient\(\) is only available inside a task handler/,
    );
    expect(submitJob).not.toHaveBeenCalled();
    expectTypeOf<typeof executeResumable>().toEqualTypeOf<
      <TId extends NonNullable<JsonValue>, TResult>(
        job: ResumableJob<TId, TResult>,
        options?: ResumableOptions,
      ) => Promise<TResult>
    >();
    expectTypeOf<ResumableOptions>().toEqualTypeOf<{
      externalIdKey?: string;
      durable?: boolean;
      resumeOnRetry?: boolean;
    }>();
    expectTypeOf<Extract<keyof ResumableJob<string, void>, string>>().toEqualTypeOf<
      | "submitJob"
      | "getJobStatus"
      | "isJobActive"
      | "isJobSucceeded"
      | "pollUntilComplete"
      | "getJobResult"
      | "resumeFailedJob"
    >();
    expectTypeOf<ResumableJob<string, void>["resumeFailedJob"]>().toEqualTypeOf<
      ((id: string, status: string) => Promise<string | null>) | undefined
    >();
    // A job ID is a JSON value that is never null, so a missing one cannot be mistaken for it.
    // @ts-expect-error a job ID is never null.
    expectTypeOf<ResumableJob<null, void>>().toBeObject();
  });

  it("types a schedule as a cron string or an opaque Timetable", () => {
    // Timetable is a type only, so an author cannot construct one or write its parse form by hand.
    expectTypeOf<typeof sdk>().not.toHaveProperty("Timetable");
    expectTypeOf<{
      __type: string;
      __kwargs: Record<string, never>;
    }>().not.toMatchTypeOf<Timetable>();
    expectTypeOf<keyof Timetable>().toEqualTypeOf<never>();
    // @ts-expect-error a number is neither a cron string nor a Timetable.
    new Dag("number_schedule", { schedule: 5 });
    expect(new Dag("string_schedule", { schedule: "0 3 * * *" }).spec.schedule).toBe("0 3 * * *");
  });

  it("exports the asset classes, and leaves the schedule builders to the schedules subpath", async () => {
    const orders = new Asset({ name: "orders" });
    const exports = new AssetAlias({ name: "exports" });
    const raw = Asset.ref({ uri: "s3://lake/raw" });

    expectTypeOf(raw).toEqualTypeOf<AssetRef>();
    expectTypeOf(orders.and(exports, raw)).toEqualTypeOf<AssetCondition>();
    expectTypeOf(Asset.any(orders, orders.and(raw))).toEqualTypeOf<AssetCondition>();
    expectTypeOf<AssetLike>().toEqualTypeOf<Asset | AssetRef | AssetAlias>();
    expectTypeOf<AssetExpression>().toEqualTypeOf<AssetLike | AssetCondition>();
    expectTypeOf<TaskSpec["inlets"]>().toEqualTypeOf<readonly AssetLike[] | undefined>();
    expectTypeOf<TaskSpec["outlets"]>().toEqualTypeOf<readonly AssetLike[] | undefined>();
    // A reference and a condition are made from an asset, so they have no constructor to import.
    expectTypeOf<typeof sdk>().not.toHaveProperty("AssetRef");
    expectTypeOf<typeof sdk>().not.toHaveProperty("AssetCondition");
    expectTypeOf<typeof sdk>().not.toHaveProperty("BaseAsset");

    const dag = new Dag("asset_surface");
    const outletCondition = () =>
      // @ts-expect-error a condition is something to schedule on, not an outlet.
      dag.task("conditional", async () => undefined, { outlets: [orders.and(raw)] });
    expect(outletCondition).toThrow("is a condition");
    dag.task("producer", async () => undefined, { inlets: [raw], outlets: [orders, exports] });

    const schedules = await import("../src/sdk/schedules.js");
    expect(Object.keys(schedules).sort()).toEqual([
      "asset",
      "assetAndTime",
      "assetOrTime",
      "continuous",
      "cron",
      "cronDataInterval",
      "cronPartition",
      "delta",
      "deltaDataInterval",
      "events",
      "multipleCron",
      "none",
      "once",
      "partitionedAsset",
      "partitionedAtRuntime",
    ]);
    expect(new Dag("asset_schedule", { schedule: schedules.asset(orders) }).dagId).toBe(
      "asset_schedule",
    );
    for (const name of Object.keys(schedules)) expect(name in sdk).toBe(false);
    expectTypeOf(schedules.cron("0 3 * * *", "UTC", { interval: 3600 })).toEqualTypeOf<Timetable>();
    expectTypeOf(schedules.assetOrTime(orders, schedules.once())).toEqualTypeOf<Timetable>();
    expect(() =>
      // @ts-expect-error a cron string is not a Timetable.
      schedules.assetOrTime(orders, "0 3 * * *"),
    ).toThrow("use schedules.cron()");
  });

  it("exports AssetWatcher and timedelta, and leaves the Python references to the python subpath", async () => {
    const python = await import("../src/sdk/python.js");
    expect(Object.keys(python).sort()).toEqual([
      "asyncCallbackRef",
      "callbackRef",
      "deadlineReferenceRef",
      "partitionMapperRef",
      "retryPolicyRef",
      "timetableRef",
      "triggerRef",
    ]);
    for (const name of Object.keys(python)) expect(name in sdk).toBe(false);

    const trigger = python.triggerRef("my_plugin.triggers.Incoming", {
      wait: timedelta({ hours: 1 }),
    });
    const watched = new Asset({
      name: "incoming",
      watchers: [new AssetWatcher({ name: "incoming_file", trigger })],
    });
    new Dag("watched_dag").task("watch", async () => undefined, { outlets: [watched] });
    const workday = python.timetableRef("my_plugin.timetables.Workday", {
      holidays: "us",
      since: new Date("2026-12-01T00:00:00Z"),
      assets: [new Asset({ name: "orders" }).or(new AssetAlias({ name: "exports" }))],
      options: { retries: [1, 2], grace: timedelta({ days: 1, hours: 2, milliseconds: 5 }) },
    });

    expectTypeOf(trigger).toEqualTypeOf<TriggerRef>();
    expectTypeOf(workday).toEqualTypeOf<Timetable>();
    expectTypeOf(
      python.partitionMapperRef("my_plugin.mappers.Fiscal"),
    ).toEqualTypeOf<PartitionMapper>();
    expectTypeOf(timedelta({ hours: 1 })).toEqualTypeOf<Timedelta>();
    expectTypeOf<Parameters<typeof timedelta>[0]>().toEqualTypeOf<TimedeltaParts>();
    expectTypeOf<PythonKwargs>().toEqualTypeOf<{ readonly [name: string]: PythonValue }>();
    expect(timedelta({ hours: 1 }).totalSeconds).toBe(3600);
    // Each is made by a builder, so there is no constructor to import.
    for (const name of ["TriggerRef", "PartitionMapper", "Timedelta", "Timetable"]) {
      expect(name in sdk).toBe(false);
    }
    // A value Python has no counterpart for is a type error, and the SDK checks it again at run time.
    expect(() =>
      // @ts-expect-error a Map is not a Python value.
      python.timetableRef("my_plugin.timetables.Workday", { calendars: new Map() }),
    ).toThrow("which a Python reference cannot take");
    expect(() =>
      // @ts-expect-error undefined is not a Python value.
      python.triggerRef("my_plugin.triggers.Incoming", { wait: undefined }),
    ).toThrow("argument wait holds undefined");
    expect(new Dag("python_schedule", { schedule: workday }).dagId).toBe("python_schedule");
  });

  it("exports the partition mapper builders under the mappers subpath, with opaque types at the root", async () => {
    const mappers = await import("../src/sdk/mappers.js");
    const schedules = await import("../src/sdk/schedules.js");
    expect(Object.keys(mappers).sort()).toEqual([
      "allowedKey",
      "chain",
      "dayWindow",
      "fanOut",
      "fixedKey",
      "hourWindow",
      "identity",
      "minimumCount",
      "monthWindow",
      "product",
      "quarterWindow",
      "rollup",
      "segmentWindow",
      "startOfDay",
      "startOfHour",
      "startOfMonth",
      "startOfQuarter",
      "startOfWeek",
      "startOfYear",
      "waitForAll",
      "weekWindow",
      "yearWindow",
    ]);
    for (const name of Object.keys(mappers)) expect(name in sdk).toBe(false);
    // Each is made by a builder, so there is no constructor to import.
    for (const name of ["PartitionMapper", "Window", "WaitPolicy"]) expect(name in sdk).toBe(false);

    const orders = new Asset({ name: "orders" });
    const day = mappers.startOfDay({ inputFormat: "%Y-%m-%dT%H", outputFormat: "%Y-%m-%d" });
    const rollup = mappers.rollup({
      upstream: mappers.startOfHour(),
      window: mappers.hourWindow({ direction: "forward" }),
      waitPolicy: mappers.minimumCount(-1),
    });
    expectTypeOf(day).toEqualTypeOf<PartitionMapper>();
    expectTypeOf(rollup).toEqualTypeOf<PartitionMapper>();
    expectTypeOf(mappers.dayWindow()).toEqualTypeOf<Window>();
    expectTypeOf(mappers.waitForAll()).toEqualTypeOf<WaitPolicy>();
    expectTypeOf<keyof PartitionMapper | keyof Window | keyof WaitPolicy>().toEqualTypeOf<never>();
    // The three are told apart by the compiler, so a window cannot stand in for a mapper.
    expectTypeOf<Window>().not.toMatchTypeOf<PartitionMapper>();
    expectTypeOf<WaitPolicy>().not.toMatchTypeOf<Window>();
    expectTypeOf<PartitionMapper>().not.toMatchTypeOf<WaitPolicy>();
    expectTypeOf<PartitionMapper>().not.toMatchTypeOf<Timetable>();
    expectTypeOf(
      schedules.partitionedAsset(orders, { defaultMapper: day }),
    ).toEqualTypeOf<Timetable>();
    expect(
      new Dag("partitioned_schedule", {
        schedule: schedules.partitionedAsset(orders, {
          defaultMapper: day,
          mappers: [[orders, rollup]],
        }),
      }).dagId,
    ).toBe("partitioned_schedule");

    // @ts-expect-error a window is not a partition mapper.
    expect(() => mappers.chain([mappers.dayWindow(), day])).toThrow("not a Window");
    expect(() =>
      // @ts-expect-error a mapper is not a window.
      mappers.rollup({ upstream: day, window: day }),
    ).toThrow("window must be a window");
    expect(() =>
      // @ts-expect-error an unknown option is a compile error.
      mappers.identity({ max: 1 }),
    ).toThrow('Unknown option "max"');
    expect(() =>
      // @ts-expect-error a rollup needs its window.
      mappers.rollup({ upstream: day }),
    ).toThrow("mappers.rollup() needs window");
  });

  it("exports public error classes", () => {
    const err = new VariableNotFoundError("missing");
    expect(err).toBeInstanceOf(Error);
    expect(err.name).toBe("VariableNotFoundError");
    expect(err.key).toBe("missing");

    const connErr = new ConnectionNotFoundError("missing_conn");
    expect(connErr).toBeInstanceOf(Error);
    expect(connErr.name).toBe("ConnectionNotFoundError");
    expect(connErr.connId).toBe("missing_conn");

    const callbackErr = new CallbackClientError("setXCom()");
    expect(callbackErr).toBeInstanceOf(Error);
    expect(callbackErr.name).toBe("CallbackClientError");
    expect(callbackErr.call).toBe("setXCom()");

    const timeoutErr = new TaskTimeoutError(30);
    expect(timeoutErr).toBeInstanceOf(Error);
    expect(timeoutErr.name).toBe("TaskTimeoutError");
    expect(timeoutErr.timeoutSeconds).toBe(30);

    // A sensor that ran past its timeout fails without retry.
    expect(new SensorTimeoutError()).toBeInstanceOf(Error);
    expect(new SensorTimeoutError()).toMatchObject({
      name: "SensorTimeoutError",
      message: "Sensor timed out",
    });
    expect(new SensorTimeoutError("too slow").message).toBe("too slow");
  });

  it("reaches the runtime only through bundle.serve(), which takes nothing", () => {
    // One verb in and one verb out: `serveDags` is gone, and the coordinator
    // stays unnamed because the object that holds the Dags serves them itself.
    expectTypeOf<Bundle["serve"]>().toEqualTypeOf<() => Promise<void>>();
    expectTypeOf<Bundle["register"]>().toEqualTypeOf<(...items: Registerable[]) => void>();
    expectTypeOf<ConstructorParameters<typeof Bundle>>().toEqualTypeOf<Registerable[]>();
    expectTypeOf<Registerable>().toEqualTypeOf<Dag | TaskHandler<never, unknown>>();
    for (const name of ["serveDags", "DagRegistry"]) {
      expect(name in sdk).toBe(false);
    }
    expectTypeOf<typeof sdk>().not.toHaveProperty("serveDags");
    expectTypeOf<typeof sdk>().not.toHaveProperty("DagRegistry");
    expectTypeOf(SUPERVISOR_API_VERSION).toMatchTypeOf<string>();
    expectTypeOf(NEVER_EXPIRE).toMatchTypeOf<symbol>();
  });

  it("keeps the Dag authoring signatures extensible via trailing specs", () => {
    // Identity, the two order-only edge verbs, and the sources a mapped task expands over;
    // the handler and the value stay hidden.
    expectTypeOf<Extract<keyof TaskRef, string>>().toEqualTypeOf<
      "dagId" | "taskId" | "before" | "after" | "map" | "zip" | "concat"
    >();
    expectTypeOf<TaskRef["dagId"]>().toEqualTypeOf<string>();
    expectTypeOf<TaskRef["taskId"]>().toEqualTypeOf<string>();
    // A reference carries its handler's return type, so a construct that needs
    // a particular one can ask for it: a narrower reference is usable wherever
    // a wider one is, and not the other way round.
    expectTypeOf<TaskRef<boolean>>().toMatchTypeOf<TaskRef>();
    expectTypeOf<TaskRef>().not.toMatchTypeOf<TaskRef<boolean>>();
    // Variadic, and each returns its own receiver rather than its arguments,
    // return type included.
    expectTypeOf<TaskRef<boolean>["before"]>().toEqualTypeOf<
      (...downstream: readonly Node[]) => TaskRef<boolean>
    >();
    expectTypeOf<TaskRef<boolean>["after"]>().toEqualTypeOf<
      (...upstream: readonly Node[]) => TaskRef<boolean>
    >();
    // A group is a scope and an edge endpoint, and nests the same way at
    // every depth.
    expectTypeOf<Extract<keyof TaskGroupRef, string>>().toEqualTypeOf<
      | "dagId"
      | "groupId"
      | "task"
      | "sensor"
      | "setup"
      | "teardown"
      | "taskGroup"
      | "if"
      | "switch"
      | "loop"
      | "before"
      | "after"
    >();
    expectTypeOf<TaskGroupRef["groupId"]>().toEqualTypeOf<string>();
    expectTypeOf<TaskGroupRef["taskGroup"]>().toEqualTypeOf<
      (groupId: string, options?: TaskGroupOptions) => TaskGroupRef
    >();
    expectTypeOf<Dag["taskGroup"]>().toEqualTypeOf<
      (groupId: string, options?: TaskGroupOptions) => TaskGroupRef
    >();
    // The options of Python's TaskGroup, spelled in camelCase.
    expectTypeOf<TaskGroupOptions>().toEqualTypeOf<{
      readonly prefixGroupId?: boolean;
      readonly groupDisplayName?: string;
      readonly tooltip?: string;
      readonly docMd?: string;
      readonly uiColor?: string;
      readonly uiFgColor?: string;
    }>();
    expectTypeOf<TaskGroupRef["before"]>().toEqualTypeOf<
      (...downstream: readonly Node[]) => TaskGroupRef
    >();
    // Both satisfy Node, which is what lets an edge join either kind.
    expectTypeOf<TaskRef>().toExtend<Node>();
    expectTypeOf<TaskGroupRef>().toExtend<Node>();
    // A helper can declare a task in either scope: both task() methods return the same factory.
    const declareIn = (scope: Dag | TaskGroupRef) => scope.task("t", async () => 1)();
    expectTypeOf(declareIn).returns.toEqualTypeOf<TaskRef<number>>();
    // setup() and teardown() take what task() takes and return the same factory, in either scope.
    const declareSetupIn = (scope: Dag | TaskGroupRef) => scope.setup("s", async () => 1)();
    const declareTeardownIn = (scope: Dag | TaskGroupRef) =>
      scope.teardown(async function t(_: { rows: number }) {}, { onFailureFailDagrun: true })({
        rows: 1,
      });
    expectTypeOf(declareSetupIn).returns.toEqualTypeOf<TaskRef<number>>();
    expectTypeOf(declareTeardownIn).returns.toEqualTypeOf<TaskRef<void>>();
    // Wiring moved to the factory call, and the spec is the trailing argument
    // itself.
    expectTypeOf<TaskOptions>().toEqualTypeOf<TaskSpec>();
    // Each input takes any upstream reference or a literal of its own type.
    expectTypeOf<TaskInputs<{ rows: number }>>().toEqualTypeOf<{ rows: TaskRef | number }>();
    expectTypeOf<TaskInput<number>>().toEqualTypeOf<TaskRef<number> | number>();
    // A handler with no arguments is called with none; one that takes an object
    // is called with its inputs named.
    expectTypeOf<TaskFactory>().toEqualTypeOf<() => TaskRef>();
    expectTypeOf<TaskFactory<void, boolean>>().toEqualTypeOf<() => TaskRef<boolean>>();
    expectTypeOf<TaskFactory<{ rows: number }>>().toBeCallableWith({ rows: 1 });
    expectTypeOf<TaskFactory<{ rows: number }>>().returns.toEqualTypeOf<TaskRef>();
    // A task with arguments can also be mapped; one without has nothing to expand.
    expectTypeOf<TaskFactory<{ rows: number }>>().toHaveProperty("expand");
    expectTypeOf<TaskFactory<{ rows: number }>>().toHaveProperty("expandKwargs");
    expectTypeOf<TaskFactory<{ rows: number }>>().toHaveProperty("partial");
    expectTypeOf<TaskFactory>().not.toHaveProperty("expand");
    expectTypeOf<ConstructorParameters<typeof Dag>>().toEqualTypeOf<[string, DagSpec?]>();
    // Overloaded, so the two forms are checked by calling them rather than by
    // matching one signature.
    const overloadedDag = new Dag("overload_dag");
    const withId = overloadedDag.task("extract", async (_: { rows: number }) => undefined);
    const withoutId = overloadedDag.task(async function transform(_: { rows: number }) {});
    expectTypeOf(withId).toEqualTypeOf<TaskFactory<{ rows: number }, undefined>>();
    expectTypeOf(withoutId).toEqualTypeOf<TaskFactory<{ rows: number }, void>>();
    // A handler's return type reaches the reference its factory hands back.
    expectTypeOf(overloadedDag.task("decide", async () => true)).toEqualTypeOf<
      TaskFactory<void, boolean>
    >();
    expectTypeOf(overloadedDag.task("plain", async () => undefined)).toEqualTypeOf<
      TaskFactory<void, undefined>
    >();
    expectTypeOf<Dag["taskIds"]>().toEqualTypeOf<readonly string[]>();
    // Both specs are all-optional, so `{}` stays assignable and a field the
    // schema gains later cannot break a call site.
    // `queue` is the one Dag field Airflow's schema does not have: a native
    // Dag's tasks all run on the same coordinator, so the queue that routes
    // them there belongs on the Dag.
    expectTypeOf<DagSpec["queue"]>().toEqualTypeOf<string | undefined>();
    // `params` is hand-written too, because the schema types it as an object of arbitrary shape.
    expectTypeOf<DagSpec["params"]>().toEqualTypeOf<Params | undefined>();
    expectTypeOf<TaskSpec["params"]>().toEqualTypeOf<Params | undefined>();
    expectTypeOf<Params>().toEqualTypeOf<Readonly<Record<string, Param>>>();
    expectTypeOf<{ value: JsonValue }>().toMatchTypeOf<Param>();
    expectTypeOf<{ required: true; schema: { type: "string" } }>().toMatchTypeOf<Param>();
    // So are the owner links, access control, run types and rerun flag of a Dag, and the executor
    // config of a task, which the schema types as objects or as nullable values.
    expectTypeOf<DagSpec["ownerLinks"]>().toEqualTypeOf<OwnerLinks | undefined>();
    expectTypeOf<DagSpec["accessControl"]>().toEqualTypeOf<AccessControl | undefined>();
    expectTypeOf<DagSpec["allowedRunTypes"]>().toEqualTypeOf<readonly DagRunType[] | undefined>();
    expectTypeOf<DagSpec["rerunWithLatestVersion"]>().toEqualTypeOf<boolean | undefined>();
    expectTypeOf<TaskSpec["executorConfig"]>().toEqualTypeOf<ExecutorConfig | undefined>();
    expectTypeOf<ExecutorConfig>().toEqualTypeOf<Readonly<Record<string, JsonValue>>>();
    const emptyDagSpec: DagSpec = {};
    const emptyTaskSpec: TaskSpec = {};
    expect([emptyDagSpec, emptyTaskSpec]).toEqual([{}, {}]);
    expectTypeOf<DagSpec["schedule"]>().toEqualTypeOf<string | Timetable | undefined>();
    expectTypeOf<DagSpec["tags"]>().toEqualTypeOf<readonly string[] | undefined>();
    expectTypeOf<DagSpec["startDate"]>().toEqualTypeOf<Date | undefined>();
    expectTypeOf<TaskSpec["retries"]>().toEqualTypeOf<number | undefined>();
    // A timedelta is seconds, not a Date, and a bool defaulting to true is
    // still a plain optional: `undefined` already means "unset".
    expectTypeOf<TaskSpec["retryDelay"]>().toEqualTypeOf<number | undefined>();
    expectTypeOf<TaskSpec["doXcomPush"]>().toEqualTypeOf<boolean | undefined>();
    expectTypeOf<TaskSpec["returnsDagResult"]>().toEqualTypeOf<boolean | undefined>();
    // Dag identity is positional, so the spec does not restate it. A task's is
    // not: it is also what an anonymous handler sets instead of being named.
    expectTypeOf<DagSpec>().not.toHaveProperty("dagId");
    expectTypeOf<TaskSpec["taskId"]>().toEqualTypeOf<string | undefined>();
    // An instance's label is a client call, since nothing renders a Jinja template.
    expectTypeOf<TaskSpec>().not.toHaveProperty("mapIndexTemplate");
    expectTypeOf<TaskSpec["maxActiveTisPerDagrun"]>().toEqualTypeOf<number | undefined>();
  });

  it("uses idiomatic TypeScript names for public client types", () => {
    expectTypeOf<TaskContext>().toEqualTypeOf<{
      readonly ti: TaskInstance;
      readonly dagRun: DagRun;
      readonly signal: AbortSignal;
      outletEvents(asset: AssetLike): OutletEventAccessor;
      triggeringAssetEvents(asset: AssetLike): readonly TriggeringAssetEvent[];
    }>();
    expectTypeOf<OutletEventAccessor>().toEqualTypeOf<{
      setExtra(extra: AssetExtra): void;
      addPartitions(keys: string | readonly string[]): void;
      add(asset: Asset | AssetRef, extra?: AssetExtra): Promise<void>;
    }>();
    expectTypeOf<TaskInstance>().toEqualTypeOf<{
      readonly taskId: string;
      readonly mapIndex: number;
      readonly expandedTiCount: number | null;
      readonly tryNumber: number;
      readonly taskRescheduleCount: number;
      readonly maxTries: number;
      readonly startDate: Date;
      readonly dagRun: DagRun;
      readonly params: Readonly<Record<string, JsonValue>>;
      readonly dagId: string;
      readonly runId: string;
    }>();
    expectTypeOf<DagRun>().toEqualTypeOf<{
      readonly dagId: string;
      readonly runId: string;
      readonly logicalDate: Date | null;
      readonly dataIntervalStart: Date | null;
      readonly dataIntervalEnd: Date | null;
      readonly runAfter: Date;
      readonly runType: DagRunType;
      readonly conf: Readonly<Record<string, JsonValue>>;
      readonly startDate: Date | null;
      readonly clearNumber: number;
      readonly partitionKey: string | null;
      readonly partitionDate: Date | null;
      readonly triggeringUserName: string | null;
      readonly note: string | null;
    }>();
    expectTypeOf<DagRunType>().toEqualTypeOf<
      | "backfill"
      | "scheduled"
      | "manual"
      | "operator_triggered"
      | "asset_triggered"
      | "asset_materialization"
    >();
    expectTypeOf<DagRunType>().toEqualTypeOf<SupervisorDagRunType>();
    expectTypeOf<GetXComOpts>().toEqualTypeOf<{
      key?: string;
      dagId?: string | null;
      runId?: string | null;
      taskId: string;
      mapIndex?: number | null;
      includePriorDates?: boolean;
    }>();
    expectTypeOf<SetXComOpts>().toEqualTypeOf<{
      key?: string;
      value: SetXComOpts["value"];
      dagId?: string | null;
      runId?: string | null;
      taskId?: string | null;
      mapIndex?: number | null;
    }>();
    expectTypeOf<ConnectionResult>().toEqualTypeOf<{
      id: string;
      type: string;
      host?: string | null;
      schema?: string | null;
      login?: string | null;
      password?: string | null;
      port?: number | null;
      extra?: string | null;
    }>();
    expectTypeOf<TaskClient["getConnection"]>().toEqualTypeOf<
      (connId: string) => Promise<ConnectionResult | null>
    >();
    expectTypeOf<TaskClient["getConnectionOrThrow"]>().toEqualTypeOf<
      (connId: string) => Promise<ConnectionResult>
    >();
    expectTypeOf<TaskClient["getXCom"]>().toEqualTypeOf<
      <T = unknown>(opts: GetXComOpts) => Promise<T | null>
    >();
    expectTypeOf<TaskClient["setVariable"]>().toEqualTypeOf<
      (key: string, value: string, description?: string | null) => Promise<void>
    >();
    expectTypeOf<TaskClient["deleteVariable"]>().toEqualTypeOf<(key: string) => Promise<void>>();
    expectTypeOf<TaskStateStoreSetOpts>().toEqualTypeOf<{
      retention?: number | typeof NEVER_EXPIRE;
    }>();
    expectTypeOf<PreviousSuccessfulDagRun>().toEqualTypeOf<{
      readonly dataIntervalStart: Date | null;
      readonly dataIntervalEnd: Date | null;
      readonly startDate: Date | null;
      readonly endDate: Date | null;
    }>();
    expectTypeOf<TaskClient["getPreviousSuccessfulDagRun"]>().toEqualTypeOf<
      () => Promise<PreviousSuccessfulDagRun | null>
    >();
    expectTypeOf<TaskClient["setDagRunNote"]>().toEqualTypeOf<(note: string) => Promise<void>>();
    expectTypeOf<TaskClient["setRenderedMapIndex"]>().toEqualTypeOf<
      (label: string) => Promise<void>
    >();
    expectTypeOf<TaskClient["inletEvents"]>().toEqualTypeOf<
      (asset: AssetLike) => InletEventAccessor
    >();
    expectTypeOf<InletEventQueryParams>().toEqualTypeOf<{
      after?: Date | string;
      before?: Date | string;
      ascending?: boolean;
      limit?: number;
      partitionKey?: string;
      partitionKeyPattern?: string;
      extra?: Readonly<Record<string, string>>;
    }>();
    expectTypeOf<InletEventFilter>().toEqualTypeOf<
      Omit<InletEventQueryParams, "ascending" | "limit">
    >();
    expectTypeOf<InletEventAccessor>().toEqualTypeOf<{
      query(params?: InletEventQueryParams): Promise<AssetEvent[]>;
      first(filter?: InletEventFilter): Promise<AssetEvent | null>;
      last(filter?: InletEventFilter): Promise<AssetEvent | null>;
    }>();
    expectTypeOf<AssetEvent>().toEqualTypeOf<{
      readonly id: number;
      readonly timestamp: Date;
      readonly extra: JsonObject | null;
      readonly asset: {
        readonly name: string;
        readonly uri: string;
        readonly group: string;
        readonly extra: JsonObject | null;
      };
      readonly sourceDagId: string | null;
      readonly sourceTaskId: string | null;
      readonly sourceRunId: string | null;
      readonly sourceMapIndex: number | null;
      readonly partitionKey: string | null;
    }>();
    expectTypeOf<TriggeringAssetEvent>().toEqualTypeOf<{
      readonly timestamp: Date;
      readonly extra: JsonObject;
      readonly asset: {
        readonly name: string;
        readonly uri: string;
        readonly extra: JsonObject;
      };
      readonly sourceDagId: string | null;
      readonly sourceTaskId: string | null;
      readonly sourceRunId: string | null;
      readonly sourceMapIndex: number | null;
      readonly sourceAliases: readonly string[];
      readonly partitionKey: string | null;
    }>();
    expectTypeOf<TaskClient["taskStateStore"]>().toEqualTypeOf<TaskStateStore>();
    expectTypeOf<TaskStateStore["get"]>().toEqualTypeOf<
      <T = unknown>(key: string) => Promise<T | null>
    >();
    expectTypeOf<TaskStateStore["set"]>().toEqualTypeOf<
      <T>(
        key: string,
        value: NonNullable<JsonValue | JsonCompatible<T>>,
        opts?: TaskStateStoreSetOpts,
      ) => Promise<void>
    >();
    expectTypeOf<TaskStateStore["delete"]>().toEqualTypeOf<(key: string) => Promise<void>>();
    expectTypeOf<TaskStateStore["clear"]>().toEqualTypeOf<() => Promise<void>>();
    expectTypeOf<TaskClient["assetStateStore"]>().toEqualTypeOf<
      (asset: Asset | AssetRef) => AssetStateStore
    >();
    expectTypeOf<AssetStateStore["get"]>().toEqualTypeOf<
      <T = unknown>(key: string) => Promise<T | null>
    >();
    expectTypeOf<AssetStateStore["set"]>().toEqualTypeOf<
      <T>(key: string, value: NonNullable<JsonValue | JsonCompatible<T>>) => Promise<void>
    >();
    expectTypeOf<AssetStateStore["delete"]>().toEqualTypeOf<(key: string) => Promise<void>>();
    expectTypeOf<AssetStateStore["clear"]>().toEqualTypeOf<() => Promise<void>>();
  });

  it("takes an asset or a reference for the asset state store, and not an alias", () => {
    function acceptsStateStoreAsset(_asset: Asset | AssetRef): void {}

    acceptsStateStoreAsset(new Asset({ name: "orders" }));
    acceptsStateStoreAsset(Asset.ref({ uri: "s3://lake/raw" }));
    // @ts-expect-error an alias stands for assets that are named when the task runs
    acceptsStateStoreAsset(new AssetAlias({ name: "daily_exports" }));
  });

  it("rejects wire-format names and non-JSON XCom values", () => {
    function acceptsGetXComOpts(_opts: GetXComOpts): void {}
    function acceptsSetXComOpts(_opts: SetXComOpts): void {}

    acceptsGetXComOpts({
      key: "result",
      dagId: "example",
      runId: "manual__2026-01-01T00:00:00+00:00",
      taskId: "extract",
      mapIndex: 0,
      includePriorDates: true,
    });
    acceptsSetXComOpts({
      key: "result",
      value: { count: 1 },
      dagId: "example",
      runId: "manual__2026-01-01T00:00:00+00:00",
      taskId: "extract",
      mapIndex: null,
    });

    // @ts-expect-error public options use dagId, not dag_id.
    acceptsGetXComOpts({ key: "result", dag_id: "example" });
    // @ts-expect-error public options use includePriorDates, not include_prior_dates.
    acceptsGetXComOpts({ key: "result", include_prior_dates: true });
    // @ts-expect-error public ConnectionResult uses id/type, not wire-format names.
    expectTypeOf<ConnectionResult>().toEqualTypeOf<{ conn_id: string; conn_type: string }>();
    // @ts-expect-error public ConnectionResult uses id/type, not connId/connType.
    expectTypeOf<ConnectionResult>().toEqualTypeOf<{ connId: string; connType: string }>();
    // @ts-expect-error public TaskContext does not expose the raw task-instance id.
    expectTypeOf<TaskContext>().toHaveProperty("taskInstanceId");
    // Never invoked: these constructor/method misuses also throw at runtime.
    const rejectsPositionalMisuse = () => {
      // @ts-expect-error dagId is positional, not an options object.
      new Dag({ dagId: "example" });
      // @ts-expect-error a task handler is required alongside an explicit id.
      new Dag("example").task("extract");
      const dag = new Dag("example");
      const extract = dag.task("extract", async () => undefined);
      // @ts-expect-error wiring belongs to the factory call, not the spec.
      dag.task("transform", async () => undefined, { inputs: { count: 1 } });
      // @ts-expect-error the spec holds task options, not task references.
      dag.task("transform2", async () => undefined, { extract });
      // @ts-expect-error a Dag spec is an options object, not a primitive.
      new Dag("spec_dag", 42);
      new Dag("scheduled_dag", { schedule: "@daily", tags: ["team-a"] });
      dag.task("transform3", async () => undefined, { retries: 2 });
      // @ts-expect-error specs use the camelCased field name, not the schema key.
      new Dag("snake_case_dag", { dag_display_name: "Example" });
      // @ts-expect-error a field the schema does not define is a typo.
      new Dag("typo_dag", { scheduled: "@daily" });
      // @ts-expect-error a timedelta field is seconds, not a Date.
      dag.task("retry_dag", async () => undefined, { retryDelay: new Date() });
      // @ts-expect-error a handler with no arguments is called with none.
      extract({ rows: 1 });
      const transform = dag.task("transform4", async (_: { rows: number }) => undefined);
      // @ts-expect-error every argument the handler declares has to be supplied.
      transform({});
      // @ts-expect-error a literal has to match its argument's type.
      transform({ rows: "many" });
      const totals = dag.task("totals", async (): Promise<{ rows: number }> => ({ rows: 1 }));
      // Inputs are named.
      transform({ rows: 1 });
      transform({ rows: totals() });
      // @ts-expect-error a bare reference is not an object of named inputs.
      transform(totals());
      const pair = dag.task(
        "pair",
        async ({ rows, region }: { rows: number; region: string }) => `${region}${rows}`,
      );
      pair({ rows: 1, region: "us" });
      // @ts-expect-error inputs are named, not given in order.
      pair(1, "us");
      // @ts-expect-error an argument cannot be skipped.
      pair({ rows: 1 });
      // @ts-expect-error each literal has to match its own argument.
      pair({ rows: "many", region: "us" });
      const stamp = dag.task("stamp", async (_: { at: Date }) => undefined);
      // @ts-expect-error a Date cannot survive the serialized Dag, so only a reference will do.
      stamp({ at: new Date() });
      // The reference an upstream call returns is always accepted.
      stamp({ at: extract() });
      // @ts-expect-error a bundle is built from Dags, not from task factories.
      new Bundle(extract);
      // @ts-expect-error serve() takes nothing; the bundle already holds it all.
      new Bundle(dag).serve(dag);
    };
    void rejectsPositionalMisuse;
    // @ts-expect-error the TaskRef handle is opaque and does not expose the handler.
    expectTypeOf<TaskRef>().toHaveProperty("handler");
    // @ts-expect-error XCom values must be JSON-compatible.
    acceptsSetXComOpts({ key: "result", value: new Date() });
    // Never invoked: only the types are checked.
    const checksClientValues = (client: TaskClient) => {
      const delays: RouteDelay[] = [{ routeId: "r1", minutes: 3 }];
      // An interface has no index signature, and is JSON all the same.
      void client.setXCom({ key: "delays", value: delays });
      void client.taskStateStore.set("delays", delays);
      // @ts-expect-error XCom values must be JSON-compatible, at any depth.
      void client.setXCom({ key: "at", value: { at: new Date() } });
      // @ts-expect-error task-state-store values must be JSON-compatible.
      void client.taskStateStore.set("at", new Date());
      // @ts-expect-error task-state-store values must not be null.
      void client.taskStateStore.set("k", null);
    };
    void checksClientValues;
  });

  it("exports ObjectStoragePath as a value a task can take, return and push", () => {
    const path = new ObjectStoragePath("s3://aws_default@bucket/key/a.json", {
      storageOptions: { anon: true },
    });
    expectTypeOf<ObjectStoragePathOptions>().toEqualTypeOf<{
      connId?: string;
      storageOptions?: Record<string, unknown>;
    }>();
    expectTypeOf(path.toJSON()).toEqualTypeOf<ObjectStoragePathEnvelope>();
    expectTypeOf<ObjectStoragePathEnvelope["__version__"]>().toEqualTypeOf<1>();
    expectTypeOf(ObjectStoragePath.fromJSON).returns.toEqualTypeOf<ObjectStoragePath>();
    expect(path.parent.join("a.json").toString()).toBe(path.toString());

    // Never invoked: only the types are checked. A path is no JSON by type, yet it is a literal
    // input and an XCom value, while a Date still is neither.
    const checksPathValues = (client: TaskClient) => {
      const dag = new Dag("object_storage_dag");
      const make = dag.task("make", async (): Promise<ObjectStoragePath> => path);
      const consume = dag.task("consume", async (_: { dest: ObjectStoragePath }) => undefined);
      consume({ dest: make() });
      consume({ dest: path });
      void client.setXCom({ key: "files", value: { files: [path] } });
      // @ts-expect-error a Date has no JSON form and encodes no envelope.
      void client.setXCom({ key: "at", value: { at: new Date() } });
    };
    void checksPathValues;
  });

  it("exports what a storage backend and the path I/O errors need", async () => {
    expectTypeOf<StorageBackend["getFs"]>().parameters.toEqualTypeOf<
      [connId: string | null, storageOptions: Readonly<Record<string, unknown>>, env: StorageEnv]
    >();
    expectTypeOf<FileSystem["list"]>().returns.toEqualTypeOf<AsyncIterable<FileInfo>>();
    expectTypeOf<FileInfo["lastModified"]>().toEqualTypeOf<Date | null>();
    expectTypeOf<StorageEnv["getConnection"]>().returns.toEqualTypeOf<Promise<ConnectionResult>>();
    expectTypeOf<StorageError["code"]>().toEqualTypeOf<StorageErrorCode>();
    expectTypeOf<ObjectStoragePath["iterdir"]>().returns.toEqualTypeOf<
      AsyncIterable<ObjectStoragePath>
    >();

    expect(new StorageNotFoundError("gone")).toMatchObject({
      name: "StorageNotFoundError",
      code: "NotFound",
    });
    expect(new StorageNotFoundError("gone")).toBeInstanceOf(StorageError);
    expect(new StorageError("bad")).toMatchObject({ name: "StorageError", code: "Other" });
    expect(new NoStorageBackendError("s3")).toMatchObject({
      name: "NoStorageBackendError",
      scheme: "s3",
    });

    const backend: StorageBackend = {
      schemes: ["public-api-scheme"],
      getFs: async () => {
        throw new StorageError("no file system");
      },
    };
    registerStorageBackend(backend);
    await expect(new ObjectStoragePath("public-api-scheme://b/k").exists()).rejects.toThrow(
      "no file system",
    );
  });

  it("exports the retry policy builders at the root, and the Python reference under the python subpath", async () => {
    const python = await import("../src/sdk/python.js");
    const rules = RetryPolicy.rules(
      RetryRule.on([TypeError, RangeError], RetryDecision.retry({ delay: 30 })),
      RetryRule.otherwise(RetryDecision.fail("unexpected")),
    );
    const ref = python.retryPolicyRef("my_policies.orders_classifier", { limit: 3 });
    const chain = RetryPolicy.chain(rules, ref, () => RetryDecision.default());
    const dag = new Dag("public_api_retry", { retryPolicy: chain });
    dag.task("opted_out", async () => undefined, { retryPolicy: RetryPolicy.none() });

    expect(new FailTaskError("no")).toMatchObject({ name: "FailTaskError", message: "no" });
    expect(Object.keys(RetryDecision).sort()).toEqual(["default", "fail", "reschedule", "retry"]);
    expect(Object.keys(RetryPolicy).sort()).toEqual(["chain", "none", "rules"]);
    expect(Object.keys(RetryRule)).toEqual([]);
    expectTypeOf(rules).toEqualTypeOf<RulesPolicy>();
    expectTypeOf(chain).toEqualTypeOf<ChainPolicy>();
    expectTypeOf(ref).toEqualTypeOf<PythonRetryPolicyRef>();
    expectTypeOf(RetryPolicy.none()).toEqualTypeOf<NoRetryPolicy>();
    expectTypeOf<ErrorClass>().toEqualTypeOf<abstract new (...args: never[]) => Error>();
    expectTypeOf<RetryPolicyFn>().parameter(1).toEqualTypeOf<RetryContext>();
    expectTypeOf<RetryContext["ti"]>().toEqualTypeOf<TaskInstance>();
    // The opaque types and the generic names stay out of the root.
    for (const name of [
      "RulesPolicy",
      "ChainPolicy",
      "NoRetryPolicy",
      "PythonRetryPolicyRef",
      "on",
      "chain",
      "retryPolicyRef",
    ]) {
      expect(name in sdk).toBe(false);
    }
    expect(dag.taskIds).toEqual(["opted_out"]);
  });

  it("exports the callback types at the root, and the builders under the python and deadlines subpaths", async () => {
    const python = await import("../src/sdk/python.js");
    const deadlines = await import("../src/sdk/deadlines.js");
    const notify = python.callbackRef("my_plugin.alerts.notify", { channel: "#ops" });
    const slack = python.asyncCallbackRef("my_plugin.alerts.slack");
    const landed = python.deadlineReferenceRef("my_plugin.deadlines.Landed");
    const escalate = (ctx: CallbackContext): void => void ctx.deadline;
    const dag = new Dag("public_api_callbacks", {
      queue: "typescript",
      onSuccessCallback: [escalate, notify],
      deadline: [
        { reference: deadlines.dagRunQueuedAt(), interval: 60, callback: escalate },
        { reference: landed, interval: 60, callback: slack },
      ],
    });
    dag.task("load", async () => undefined, { onFailureCallback: notify });

    expect(Object.keys(deadlines).sort()).toEqual([
      "averageRuntime",
      "dagRunLogicalDate",
      "dagRunQueuedAt",
      "fixedDatetime",
    ]);
    expectTypeOf(notify).toEqualTypeOf<PythonCallbackRef>();
    expectTypeOf(slack).toEqualTypeOf<PythonAsyncCallbackRef>();
    expectTypeOf(landed).toEqualTypeOf<DeadlineReference>();
    expectTypeOf(
      deadlines.fixedDatetime("2026-12-31T00:00:00Z"),
    ).toEqualTypeOf<DeadlineReference>();
    expectTypeOf<Callbacks>().toEqualTypeOf<Callback | readonly Callback[]>();
    expectTypeOf<Callback>().toEqualTypeOf<CallbackFn | PythonCallbackRef>();
    expectTypeOf<CallbackFn>().parameter(0).toEqualTypeOf<CallbackContext>();
    expectTypeOf<CallbackContext["source"]>().toEqualTypeOf<"task" | "dag" | "deadline">();
    expectTypeOf<CallbackContext["ti"]>().toEqualTypeOf<CallbackTaskInstance | null>();
    expectTypeOf<CallbackContext["dagRun"]>().toEqualTypeOf<DagRun | null>();
    expectTypeOf<CallbackTaskInstance["dagRun"]>().toEqualTypeOf<DagRun | null>();
    expectTypeOf<DeadlineInfo>().toEqualTypeOf<{
      readonly id: string;
      readonly deadlineTime: Date;
    }>();
    expectTypeOf<DeadlineAlert["callback"]>().toEqualTypeOf<
      CallbackFn | PythonCallbackRef | PythonAsyncCallbackRef
    >();
    expectTypeOf<DagSpec["deadline"]>().toEqualTypeOf<readonly DeadlineAlert[] | undefined>();
    expectTypeOf<TaskSpec["onExecuteCallback"]>().toEqualTypeOf<Callbacks | undefined>();
    // An async reference belongs in a deadline alert, so a callback field does not take one.
    expectTypeOf<Callbacks>().not.toMatchTypeOf<PythonAsyncCallbackRef>();
    // The email fields are gone, since a Lang SDK task has no email.
    expectTypeOf<TaskSpec>().not.toHaveProperty("emailOnFailure");
    expectTypeOf<TaskSpec>().not.toHaveProperty("emailOnRetry");
    for (const name of [
      "callbackRef",
      "asyncCallbackRef",
      "deadlineReferenceRef",
      "dagRunQueuedAt",
      "fixedDatetime",
      "PythonCallbackRef",
      "DeadlineReference",
    ]) {
      expect(name in sdk).toBe(false);
    }
    expect(dag.taskIds).toEqual(["load"]);
  });

  it("exports what task mapping needs", () => {
    // The only new value: a handler or a map() callable throws it to skip its instance.
    expect(new SkipError()).toBeInstanceOf(Error);
    expect(new SkipError()).toMatchObject({ name: "SkipError", message: "Skipped" });
    expect(new SkipError("no rows").message).toBe("no rows");
    // A mapped task's reference goes on edges and into an expand, but is no TaskRef.
    expectTypeOf<MappedTaskRef<number>>().toMatchTypeOf<Node>();
    expectTypeOf<MappedTaskRef<number>>().not.toMatchTypeOf<TaskRef>();
    expectTypeOf<Extract<keyof MappedTaskRef, string>>().toEqualTypeOf<
      "dagId" | "taskId" | "before" | "after" | "map" | "zip" | "concat"
    >();
    // A reduce reads on demand.
    expectTypeOf<XComSequence<number>["length"]>().toEqualTypeOf<() => Promise<number>>();
    expectTypeOf<XComSequence<number>>().toMatchTypeOf<AsyncIterable<number>>();
  });
});
