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

# TypeScript SDK examples

Example Dags for the Apache Airflow TypeScript SDK. See the [TypeScript SDK guide][guide] for the full documentation.

[guide]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/typescript.html

## Build

Build the SDK and the packages the examples import, then the example bundles into `dist/`:

```bash
cd ts-sdk
pnpm install
pnpm run build
pnpm run build:packages

cd example
pnpm install
pnpm run build               # dist/bundle.min.mjs
pnpm run build:hitl          # dist/hitl.min.mjs
pnpm run build:ai-approval   # dist/ai-approval.min.mjs
pnpm run build:features      # dist/<feature>.min.mjs for each file in src/features
pnpm run build:all           # every bundle above
```

Pass feature names to pack only some of them, for example `pnpm run build:features assets callbacks`.

## Layout

| Path                        | Holds                                                                                  |
| --------------------------- | -------------------------------------------------------------------------------------- |
| `src/*.ts`                  | The first examples: `main.ts`, `hitl.ts`, and `ai-approval.ts`                         |
| `src/features/<feature>.ts` | One bundle per feature. A file registers its Dags and ends with `await bundle.serve()` |
| `dags/`                     | Python Dag files with a stub TaskHandler, to copy into your Dags folder                |
| `plugins/`                  | Python plugins that examples use, to copy into your plugins folder                     |

Every file in `src/features` is packed. Start the name of a scratch file with `_` to leave it out.

## Configure Airflow

Register `dist/` as a Dag bundle, and route the `typescript` queue to the Node.js coordinator:

```bash
export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[
  {"name": "dags-folder", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {}},
  {
    "name": "ts-task-handlers",
    "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
    "kwargs": {"path": "/absolute/path/to/airflow/ts-sdk/example/dist"}
  }
]'
export AIRFLOW__SDK__COORDINATORS='{
  "ts": {
    "classpath": "airflow.sdk.coordinators.node.NodeCoordinator",
    "kwargs": {"task_handler_bundle_name": "ts-task-handlers"}
  }
}'
export AIRFLOW__SDK__QUEUE_TO_COORDINATOR='{"typescript": "ts"}'
```

The workers and the Dag processor need Node.js 22 or later on `PATH`.

## Dag definition

These Dags are declared entirely in TypeScript:

| Dag                         | Source                               | Shows                                                                                  |
| --------------------------- | ------------------------------------ | -------------------------------------------------------------------------------------- |
| `typescript_native_example` | `src/native.ts`                      | Task inputs, a task group, `dag.if`, `dag.switch`, and `triggerDagRun`                 |
| `ts_hitl_*`                 | `src/hitl.ts`                        | One Dag per human-in-the-loop feature, such as approvals, options, timeouts, and forms |
| `ts_hitl_ai_approval`       | `src/ai-approval.ts`                 | An agent that asks a person to review its tool call before it acts                     |
| `ts_operator_lifecycle*`    | `src/features/operator-lifecycle.ts` | Operator classes with template fields, `preExecute`, `postExecute`, and `onKill`       |
| `ts_dag_result`             | `src/features/dag-result.ts`         | Tasks marked with `returnsDagResult`, whose return values are the Dag run's result     |
| `ts_dag_result_mapped`      | `src/features/dag-result.ts`         | A mapped task marked with `returnsDagResult`, whose result is a list                   |
| `ts_dag_result_invalid`     | `src/features/dag-result-invalid.ts` | A result task that pushes no value, so the Dag processor refuses the Dag               |
| `ts_mapped_tasks*`          | `src/features/mapped-tasks.ts`       | Task mapping with `expand`, `expandKwargs`, `partial`, `map`, `zip`, and `concat`      |
| `ts_task_loop*`             | `src/features/task-loop.ts`          | Loops that stop on a gate or a count, and a gate that fails at `maxIterations`         |
| `ts_setup_teardown*`        | `src/features/setup-teardown.ts`     | A setup and a teardown around a cluster, in a Dag and in task groups                   |
| `ts_object_storage*`        | `src/features/object-storage.ts`     | Paths as XCom values, with reads and writes on local, memory, and S3 files             |
| `ts_resumable`              | `src/features/resumable.ts`          | A retry that reconnects to a Glue job or an LLM job instead of submitting it again     |
| `ts_sensors*`               | `src/features/sensors-deferral.ts`   | Sensors that poke or reschedule, back off, time out, or fail softly                    |
| `ts_providers`              | `src/features/providers.ts`          | Python provider operators, and the TypeScript Amazon provider with its hook and sensor |
| `ts_sched_*`                | `src/features/assets.ts`             | Schedules as strings: a preset, a cron expression, `@once`, and `@continuous`          |
| `ts_timetable_*`            | `src/features/assets.ts`             | One builder of `schedules` for each Dag, such as cron, delta, event dates, and assets  |
| `ts_workday`                | `src/features/assets.ts`             | A timetable class that a plugin registers, with a duration, a date, and a map          |
| `ts_assets_*`               | `src/features/assets.ts`             | Assets as inlets and outlets, events with extra and partition keys, and Dags on them   |
| `ts_partition_*`            | `src/features/assets.ts`             | Partition mappers on a partitioned asset schedule                                      |
| `ts_watch_consumer`         | `src/features/assets.ts`             | A Dag that runs when the trigger of an asset watcher fires                             |
| `ts_assets_invalid`         | `src/features/assets-invalid.ts`     | A timetable class that no plugin registers, so the Dag processor refuses the Dag       |
| `ts_retry_policy`           | `src/features/retry-policy.ts`       | A Dag policy of SDK rules and a Python policy, which tasks keep, replace, or skip      |
| `ts_callbacks*`             | `src/features/callbacks.ts`          | Dag, task, and deadline callbacks, as functions and as Python callbacks                |

`typescript_native_example` triggers `typescript_example`, so set up the [Python Dags](#python-dag-with-stub-taskhandler) too.
Set the `typescript_native_cadence` Variable to `weekly` to take the other branch of `dag.switch`.

```bash
airflow dags trigger typescript_native_example
```

Answer the human-in-the-loop requests on the **Required Actions** page.

The `ts_object_storage*` Dags need an S3 endpoint behind the `aws_default` connection with a bucket named `demo`,
and `opendal` next to the bundle, which `pnpm install` in this directory provides. Their error cases read more
connections, which `test_ts_sdk_object_storage.py` in `airflow-e2e-tests` creates.

`ts_resumable` kills its own process on the first try of a task, so the retry has a job to find. It needs `aws_default`
pointing at a moto server, which must move a Glue job run one state per read, and `pydanticai_default` pointing at
`tools/mock-llm-job-server.mjs`. The header of `src/features/resumable.ts` gives the commands.

`ts_sensors` waits for a Variable that its `arm_flag` task sets after 25 seconds. `ts_sensors_default_timeout` has a sensor
with no `timeout`, so it fails at `[sensors] default_timeout`, which is 7 days unless you set it lower.

`ts_providers` needs the connection `aws_default`, which points at an S3 and Redshift Data endpoint such as moto, and
the connection `pydanticai_default`. Its `ts_*` tasks run the TypeScript Amazon provider, which reaches S3 through
`opendal`. `ts_providers_python` runs the same provider from a Python Dag, so it also needs
`apache-airflow-providers-ts-amazon` installed and the coordinator's `node_modules_path` set to the `node_modules`
directory here. `ts_providers_python_unrouted` fails on purpose, because its task has no `queue`.

The `ts_workday` and `ts_partition_plugin` Dags use the plugins in `plugins/`: `ts_example_timetables.py` registers
`WorkdayTimetable` and `ts_example_partition_mappers.py` registers `FiscalQuarterMapper`. Copy both into your plugins
folder, so the Dag processor and the API server can load them. `ts_assets_filters` filters events by a partition key
pattern, which needs `[api] regexp_query_timeout` above 0. `ts_watch_consumer` runs when the file
`/tmp/airflow-assets/incoming.csv` exists, and the trigger deletes it, so unpause the Dag and run
`touch /tmp/airflow-assets/incoming.csv` where the triggerer runs.

`ts_retry_policy` names the Python policy `StatusPolicy` from `plugins/ts_example_retry_policies.py`, so copy that file
into your plugins folder too. It reads the Variables `retry_demo_flag` (`on`), `retry_demo_busy_count` (`0`), and
`retry_demo_secret_password`, which you create first. Its `llm_policy` task runs `LLMRetryPolicy` from the Common AI
provider on the connection `pydanticai_default`. Most of its tasks fail on purpose, and `summary` runs after them.

`ts_callbacks` names Python callbacks in `plugins/callbacks_plugin.py`, which also registers the deadline reference
`EveryRun`, so copy that file into your plugins folder. `plugins/callbacks_listener.py` is a listener that logs the
hooks it gets. Trigger `ts_callbacks` with `{"fail": true}` to fail `boom`. A Dag callback and a deadline callback run
outside the task, so every callback also appends a line to `ts-callbacks.jsonl`, `py-callbacks.jsonl`, or
`listener.jsonl` in `$CALLBACK_MARK_DIR` (default `/tmp`). Set it where the Dag processor and the workers run.
`ts_callbacks_deadline` misses a 5 second alert, and `ts_callbacks_interrupt` kills its own supervisor, so Airflow fails
the task. `ts_callbacks_overtime` has a success callback that outlasts `[core] task_success_overtime`.

## Python Dag with stub TaskHandler

These Dags are declared in Python, and their stub tasks are implemented in TypeScript:

| Dag                           | Source                                                                  | Shows                                                                         |
| ----------------------------- | ----------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| `typescript_example`          | `dags/typescript_example.py`, `src/main.ts`                             | Variables, Connections, XComs, and the task state store                       |
| `typescript_taskflow_example` | `dags/typescript_taskflow_example.py`, `src/taskflow.ts`                | TaskFlow arguments passed from Python to TypeScript handlers                  |
| `ts_operator_lifecycle_stub`  | `dags/operator_lifecycle_stub.py`, `src/features/operator-lifecycle.ts` | Stub tasks that run through the same lifecycle as an operator class           |
| `ts_dag_result_stub`          | `dags/dag_result_stub.py`, `src/features/dag-result.ts`                 | A stub task marked with `@result`, whose return value is the Dag run's result |
| `ts_mapped_tasks_stub`        | `dags/mapped_tasks_stub.py`, `src/features/mapped-stubs.ts`             | Mapped stub tasks, with arguments Airflow resolves before the handler runs    |
| `ts_task_loop_stub`           | `dags/task_loop_stub.py`, `src/features/task-loop.ts`                   | Stub tasks in a loop with a Python gate, and one that reads every iteration   |
| `ts_setup_teardown_stub`      | `dags/setup_teardown_stub.py`, `src/features/setup-teardown.ts`         | A `@setup` and a `@teardown` stub task, with handlers that run in TypeScript  |
| `ts_object_storage_stub`      | `dags/object_storage_stub.py`, `src/features/object-storage.ts`         | Stub tasks that exchange paths with Python tasks                              |
| `ts_resumable_stub`           | `dags/resumable_stub.py`, `src/features/resumable.ts`                   | A stub task whose handler reconnects to a Glue job after a crash              |
| `ts_sensors_stub`             | `dags/sensors_stub.py`, `src/features/sensors-deferral.ts`              | A stub task whose handler is a sensor, rescheduled until a Variable is `yes`  |
| `ts_providers_python*`        | `dags/providers_python.py`                                              | Operators of the TypeScript Amazon provider, run by the provider runner       |
| `ts_assets_stub*`             | `dags/assets_stub.py`, `src/features/assets.ts`                         | Stub tasks that emit and read assets, and a Dag that runs on their event      |
| `ts_retry_policy_stub`        | `dags/retry_policy_stub.py`, `src/features/retry-policy.ts`             | Stub tasks that retry by `retries` only, as a handler takes no policy         |
| `ts_retry_policy_invalid`     | `dags/retry_policy_invalid.py`                                          | A stub task with its own `retry_policy`, so the Dag processor refuses it      |
| `ts_callbacks_stub`           | `dags/callbacks_stub.py`, `src/features/callbacks.ts`                   | Stub tasks without callbacks, in a Dag with a Python failure callback         |
| `ts_callbacks_invalid`        | `dags/callbacks_invalid.py`                                             | A stub task with its own callback, so the Dag processor refuses it            |

Copy the Dag files you want from `dags/` into your Airflow Dags folder, and create the Variable and Connection
`typescript_example` reads:

```bash
airflow variables set typescript_example_greeting "hello from Airflow"
airflow connections add typescript_example_http \
  --conn-type http \
  --conn-host example.com \
  --conn-login user \
  --conn-password pass
```

```bash
airflow dags trigger typescript_example
airflow dags trigger typescript_taskflow_example
```
