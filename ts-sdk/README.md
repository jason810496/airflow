<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# Airflow TypeScript SDK

Write Apache Airflow Dags in TypeScript, and run them on Node.js.

**Status:** Experimental · API may change · Node 22.12+ · ES modules, `require()` also works

## Installation

```bash
npm install @apache-airflow/ts-sdk@1.0.0
npm install --save-dev esbuild
```

## Quick start

Declare a Dag in `src/main.ts`:

```ts
import { Bundle, Dag } from "@apache-airflow/ts-sdk";

const dag = new Dag("ts_hello", { schedule: "@daily", queue: "typescript" });

const extract = dag.task("extract", async (): Promise<number> => 42);
const report = dag.task("report", async ({ rows }: { rows: number }) => {
  console.log(`extracted ${rows} rows`);
});

report({ rows: extract() });

await new Bundle(dag).serve();
```

Build it into a single file:

```bash
npx airflow-ts-pack src/main.ts --outdir dist
```

Put `dist/bundle.min.mjs` in a Dag bundle, such as the default `dags-folder` bundle, and send the `typescript`
queue to the Node.js coordinator in `airflow.cfg`:

```ini
[sdk]
coordinators = {"ts": {"classpath": "airflow.sdk.coordinators.node.NodeCoordinator"}}
queue_to_coordinator = {"typescript": "ts"}
```

Airflow reads the bundle like any other Dag file: `ts_hello` shows up in the UI, runs on its schedule, and
`report` receives the value `extract` returned.

## Learn more

The [TypeScript SDK guide][guide] covers:

| Topic                                                                                                     | Guide section                                                  |
| --------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| Task inputs, options, order-only dependencies, task groups, task loops, branching, triggering another Dag | [Declaring a Dag in TypeScript][declaring-a-dag-in-typescript] |
| `approval` and `hitl` tasks that wait for a person                                                        | [Human-in-the-loop tasks][human-in-the-loop-tasks]             |
| `getContext()`, `getClient()` and the `TaskClient`                                                        | [Writing tasks][writing-tasks]                                 |
| `executeResumable`, which makes a retry reconnect to an external job instead of submitting it again       | [Resumable jobs][resumable-jobs]                               |
| `dag.sensor` and `TaskHandler.sensor`, which wait for a condition in `poke` or `reschedule` mode           | [Sensors][sensors]                                             |
| `ObjectStoragePath` and the storage package for S3, Google Cloud Storage and Azure                        | [Object storage][object-storage]                               |
| Python provider bindings, the TypeScript Amazon provider, and writing a provider                          | [Providers][providers]                                         |
| Assets, asset schedules and timetables, asset events, and the asset state store                           | [Assets][assets]                                               |
| `retryPolicy` on a Dag or task, which decides to retry, fail or reschedule from the error                 | [Retry policies][retry-policies]                               |
| Callbacks on a Dag or task, deadline alerts, and Python listeners                                         | [Callbacks and deadline alerts][callbacks]                     |
| Building a bundle with `airflow-ts-pack`                                                                  | [Building a bundle][building-a-bundle]                         |
| Where to deploy a bundle, and the `NodeCoordinator` options                                               | [Deploying][deploying]                                         |
| What a Dag declared in TypeScript cannot do yet                                                           | [Limitations][limitations]                                     |

See [`example/`](https://github.com/apache/airflow/tree/main/ts-sdk/example) for a working project.

[guide]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html
[declaring-a-dag-in-typescript]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#declaring-a-dag-in-typescript
[human-in-the-loop-tasks]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#human-in-the-loop-tasks
[writing-tasks]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#writing-tasks
[resumable-jobs]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#resumable-jobs
[sensors]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#sensors
[object-storage]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#object-storage
[providers]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#providers
[assets]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#assets
[retry-policies]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#retry-policies
[callbacks]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#callbacks-and-deadline-alerts
[building-a-bundle]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#building-a-bundle
[deploying]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#deploying
[limitations]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html#limitations

## Compatibility matrix

Which features the TypeScript SDK supports, and the Airflow and SDK versions that first shipped each one.
The minimum Airflow version applies to the current SDK release, so a feature's "Since (Airflow)"
can be earlier.
Each row and its tier (MUST, SHOULD, MAY) is defined in the
[Language SDK conformance spec](https://github.com/apache/airflow/blob/main/contributing-docs/30_new_language_sdk.rst#conformance).

<!--
Generated from capabilities.yaml by the update-ts-sdk-readme-matrix prek hook: edit the manifest, not the table.
-->

<!-- BEGIN AUTO-GENERATED LANG-SDK COMPAT MATRIX -->

*Min. Airflow version: 3.5.0 · supervisor schema: 2027-02-28*

*Marks: ✓ supported · ✗ not supported · n/a not applicable. Tiers: MUST is required, SHOULD is expected, MAY is optional. A tier marked † applies only when `dag-definition-authoring` is supported.*

| Dimension | Tier | Supported | Since (Airflow) | Since (SDK) | Notes |
|---|---|---|---|---|---|
| **Dag definition** |  |  |  |  |  |
| capability: `dag-definition-authoring` | SHOULD | ✓ | 3.4.0 | 1.0.0 | new Dag |
| capability: `dag-args` | MUST † | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `timetable` | MAY † | ✓ | 3.5.0 | 1.1.0 | cron expression, preset, schedules builders, and timetableRef for a plugin timetable |
| capability: `task-args` | MUST † | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `dag-params` | MUST † | ✓ | 3.5.0 | 1.1.0 | params on Dag and task; getParams() |
| capability: `dag-callbacks` | MAY † | ✓ | 3.5.0 | 1.1.0 | onSuccessCallback and onFailureCallback, as functions or callbackRef |
| capability: `deadline-alerts` | MAY † | ✓ | 3.5.0 | 1.1.0 | SDK functions and Python references; custom references through python.deadlineReferenceRef |
| capability: `explicit-dependencies` | MUST † | ✓ | 3.4.0 | 1.0.0 | before / after |
| capability: `edge-labels` | MAY † | ✓ | 3.4.0 | 1.0.0 | label(task, text) |
| capability: `taskflow-dependencies` | MUST † | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `task-group` | MAY † | ✓ | 3.4.0 | 1.0.0 | dag.taskGroup |
| capability: `setup-teardown` | MAY † | ✓ | 3.5.0 | 1.1.0 | dag.setup / dag.teardown |
| capability: `if-else-branching` | SHOULD † | ✓ | 3.4.0 | 1.0.0 | dag.if |
| capability: `switch-case-branching` | SHOULD † | ✓ | 3.4.0 | 1.0.0 | dag.switch |
| capability: `trigger-dag-run` | MAY † | ✓ | 3.4.0 | 1.0.0 | triggerDagRun |
| capability: `operator-interface` | MAY † | ✓ | 3.5.0 | 1.1.0 | BaseOperator, defineProviderOperator |
| capability: `dynamic-dag-generation` | MAY † | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `human-in-the-loop` | MAY † | ✓ | 3.4.0 | 1.0.0 | approval() / hitl() |
| capability: `task-test` | SHOULD † | ✗ | – | – | a handler can be unit-tested through bundle.getTaskHandler(), but there is no local task runner yet; the "airflow tasks test" command does not take a TypeScript Dag |
| capability: `dag-test` | SHOULD † | ✗ | – | – | no local Dag runner yet; the "airflow dags test" command does not take a TypeScript Dag |
| capability: `asset-definition` | MAY † | ✓ | 3.5.0 | 1.1.0 | Asset, AssetAlias, Asset.ref and AssetWatcher |
| capability: `asset-scheduling` | MAY † | ✓ | 3.5.0 | 1.1.0 | schedules.asset, assetOrTime, assetAndTime and partitionedAsset |
| capability: `mapped-task-groups` | MAY † | ✗ | – | – | dag.taskGroup takes no inputs to expand over |
| capability: `mapped-operator-tasks` | MAY † | ✗ | – | – | triggerDagRun takes no arguments to expand |
| capability: `mapped-deciders` | MAY † | ✗ | – | – | dag.if and dag.switch take no expand |
| capability: `mapped-tasks` | MAY † | ✓ | 3.5.0 | 1.1.0 | expand, expandKwargs, partial, map, zip, concat and a reduce over a mapped task |
| capability: `task-loops` | MAY † | ✓ | 3.5.0 | 1.1.0 | taskGroup(...).loop |
| capability: `asset-inlets-outlets` | MAY † | ✓ | 3.5.0 | 1.1.0 | inlets and outlets of dag.task |
| capability: `task-callbacks` | MAY † | ✓ | 3.5.0 | 1.1.0 | onExecuteCallback, onSuccessCallback, onFailureCallback, onRetryCallback and onSkippedCallback |
| capability: `dag-result` | MAY † | ✓ | 3.5.0 | 1.1.0 | returnsDagResult task option |
| capability: `sensors` | MAY † | ✓ | 3.5.0 | 1.1.0 | dag.sensor, and a BaseSensor class in poke and reschedule mode |
| capability: `provider-operators` | MAY † | ✓ | 3.5.0 | 1.1.0 | generated bindings of Python providers, and the TypeScript amazon provider |
| **Python Dag with stub TaskHandler** |  |  |  |  |  |
| capability: `mixed-lang-stub-target` | MUST | ✓ | 3.4.0 | 1.0.0 | @task.stub |
| capability: `taskflow-binding` | MUST | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `mapped-tasks` | MAY | ✓ | 3.5.0 | 1.1.0 | each instance gets the arguments Airflow resolved for its map index |
| capability: `task-loops` | MAY | ✓ | 3.5.0 | 1.1.0 | getLoop() in a stub handler |
| capability: `asset-inlets-outlets` | MAY | ✓ | 3.5.0 | 1.1.0 | the inlets and outlets of the @task.stub |
| capability: `task-callbacks` | MAY | ✗ | – | – | a Python-declared task callback does not run for a stub task |
| capability: `dag-result` | MAY | ✓ | 3.5.0 | 1.1.0 | a Python @result on a @task.stub |
| capability: `sensors` | MAY | ✓ | 3.5.0 | 1.1.0 | TaskHandler.sensor |
| capability: `provider-operators` | MAY | ✓ | 3.5.0 | 1.1.0 | a Python wrapper of a TypeScript provider runs in airflow-ts-provider-runner |
| **Task runtime** |  |  |  |  |  |
| capability: `task-logging` | MUST | ✓ | 3.4.0 | 1.0.0 | structured records over the log socket |
| capability: `xcom-read-write` | MUST | ✓ | 3.4.0 | 1.0.0 | getXCom / setXCom |
| capability: `custom-xcom-backend` | MAY | ✓ | 3.5.0 | 1.0.0 | the supervisor runs the configured [core] xcom_backend |
| capability: `connection-read` | MUST | ✓ | 3.4.0 | 1.0.0 | getConnection |
| capability: `variable-read-write` | MUST | ✓ | 3.4.0 | 1.0.0 | getVariable / setVariable / deleteVariable |
| capability: `self-contained-bundle` | MUST | ✓ | 3.4.0 | 1.0.0 | Airflow metadata embedded in the bundle |
| capability: `retry-policy` | MAY | ✓ | 3.5.0 | 1.1.0 | retryPolicy on a Dag or task; SDK policies, and Python policies through retryPolicyRef |
| capability: `task-state-store` | MAY | ✓ | 3.4.0 | 1.0.0 | taskStateStore.get / set / delete / clear |
| capability: `asset-state-store` | MAY | ✓ | 3.5.0 | 1.1.0 | getClient().assetStateStore(asset) |
| capability: `asset-event-emit` | MAY | ✓ | 3.5.0 | 1.1.0 | getContext().outletEvents(asset) |
| capability: `asset-event-read` | MAY | ✓ | 3.5.0 | 1.1.0 | getClient().inletEvents(asset) and getContext().triggeringAssetEvents(asset) |
| capability: `object-store` | MAY | ✓ | 3.5.0 | 1.1.0 | ObjectStoragePath; file built in, s3, memory, gs and abfs through @apache-airflow/ts-sdk-storage |
| capability: `listeners` | MAY | ✓ | 3.5.0 | 1.1.0 | through Python listeners: a task of a Dag definition fires the hooks of the registered listeners |
| **TaskInstance states** |  |  |  |  |  |
| state: `success` | MUST | ✓ | 3.4.0 | 1.0.0 |  |
| state: `failed` | MUST | ✓ | 3.4.0 | 1.0.0 |  |
| state: `up_for_retry` | MUST | ✓ | 3.4.0 | 1.0.0 | RetryTask |
| state: `skipped` | SHOULD | ✓ | 3.4.0 | 1.0.0 | triggerDagRun, sensors with softFail or neverFail, SkipError |
| state: `deferred` | MAY | ✓ | 3.4.0 | 1.0.0 | triggerDagRun with deferrable only; no author-facing deferral |
| state: `up_for_reschedule` | MAY | ✓ | 3.5.0 | 1.1.0 | sensors in reschedule mode, and a retry policy's reschedule decision |
| state: `awaiting_input` | MAY | ✓ | 3.4.0 | 1.0.0 | approval() / hitl() in a Dag definition |
| state: `removed` | MAY | ✓ | 3.4.0 | 1.0.0 |  |

<!-- END AUTO-GENERATED LANG-SDK COMPAT MATRIX -->

## Links

- [TypeScript SDK guide (staged docs)](https://airflow.staged.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html)
  (how Airflow runs TypeScript task handlers)
- [API reference (staged)](https://airflow.staged.apache.org/docs/ts-sdk/stable/)
  (generated from the TypeScript sources)
- [Source](https://github.com/apache/airflow/tree/main/ts-sdk): the `ts-sdk/` directory of the Apache Airflow monorepo
- [Issues](https://github.com/apache/airflow/issues): bug reports and feature requests
- [Website](https://airflow.apache.org) · [Slack](https://s.apache.org/airflow-slack)
- [Developing this package](https://github.com/apache/airflow/blob/main/ts-sdk/DEVELOPMENT.md)
  (local build, docs, and the release workflow)
