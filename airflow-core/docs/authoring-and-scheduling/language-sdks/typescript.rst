 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _typescript-sdk:

TypeScript SDK
==============

|experimental|

The TypeScript SDK lets you write Airflow Dags and tasks in TypeScript, or plain JavaScript, and run them on
Node.js. There are two ways to use it:

* **Dag definition.** The schedule, the tasks, their options and the dependencies between them are all written
  in TypeScript, with no Python file involved. See :ref:`typescript-sdk/dag-definition`.
* **Python Dag with stub TaskHandler.** A Python Dag declares the tasks with ``@task.stub`` and wires them
  together, and a TypeScript ``TaskHandler`` implements each one. See :ref:`typescript-sdk/stub-tasks`.

Both use the same task API and the same build tool, and one bundle can serve both.

The SDK is the ``@apache-airflow/ts-sdk`` npm package (ESM-only). Its API may change.

.. warning::

  Install an available release from npm. To try an unreleased change, build it from source in the
  `ts-sdk/ <https://github.com/apache/airflow/tree/main/ts-sdk>`__ directory of the Airflow repository
  and depend on it locally (see ``ts-sdk/example/`` for a working setup).

.. seealso::

  For the full API reference (``Dag``, ``Bundle``, ``TaskHandler``, ``withArgNames``, the task getters,
  ``TaskClient``, supporting types, and exceptions), see the
  `TypeScript SDK API reference <https://airflow.apache.org/docs/ts-sdk/stable/>`__.

.. contents:: Contents
   :local:
   :depth: 2

Prerequisites
-------------

* Node.js 22 or later on the Airflow workers. A Dag declared in TypeScript also needs Node.js on the Dag
  processor, which runs the bundle to read the Dag. To add Node.js to the Airflow image, extend it as
  described in :doc:`docker-stack:build`. If ``node`` is not on the ``PATH``, set the coordinator's
  ``node_executable`` (see :ref:`typescript-sdk/coordinator-config`).
* The ``apache-airflow-task-sdk`` package, installed with Airflow, provides
  :class:`~airflow.sdk.coordinators.node.NodeCoordinator`, which runs the TypeScript code. No other Python
  package is needed.
* A TypeScript project with the SDK installed (see :ref:`typescript-sdk/create-project`).

.. _typescript-sdk/create-project:

Create a project
----------------

There is no project template, so start from an empty npm project. The SDK is ESM-only and the Dag file uses
top-level ``await``, so the project has to be an ES module. Install the SDK, ``esbuild`` to build the bundle,
and TypeScript to type check the Dag:

.. code-block:: bash

    mkdir my-dags && cd my-dags
    npm init -y
    npm pkg set type=module
    npm install @apache-airflow/ts-sdk
    npm install --save-dev esbuild typescript @types/node

Add a ``tsconfig.json`` that resolves modules the way Node.js does:

.. code-block:: json

    {
      "compilerOptions": {
        "target": "ES2022",
        "module": "NodeNext",
        "moduleResolution": "NodeNext",
        "strict": true,
        "noEmit": true,
        "types": ["node"]
      },
      "include": ["src"]
    }

``airflow-ts-pack`` builds the bundle without type checking it, so a Dag with a type error still builds. Run
``npx tsc`` before building to catch mistakes such as a misspelled task input.

.. _typescript-sdk/quick-start:

Quick start
-----------

This example declares a whole Dag in TypeScript, builds it into a bundle, and deploys it, with no Python
file involved.

Declare a Dag in ``src/main.ts``:

.. code-block:: typescript

    import { Bundle, Dag } from "@apache-airflow/ts-sdk";

    const dag = new Dag("ts_hello", { schedule: "@daily", queue: "typescript" });

    const extract = dag.task("extract", async (): Promise<number> => 42);
    const report = dag.task("report", async ({ rows }: { rows: number }) => {
      console.log(`extracted ${rows} rows`);
    });

    report({ rows: extract() });

    await new Bundle(dag).serve();

Type check it, then build it into a single file:

.. code-block:: bash

    npx tsc
    npx airflow-ts-pack src/main.ts --outdir dist

Make sure ``dist/bundle.min.mjs`` is in a Dag bundle, for example the default ``dags-folder`` bundle, which
reads the ``[core] dags_folder`` directory (see :doc:`Dag bundles </administration-and-deployment/dag-bundles>`).
Then send the ``typescript`` queue to the Node.js coordinator in ``airflow.cfg``:

.. code-block:: ini

    [sdk]
    coordinators = {"ts": {"classpath": "airflow.sdk.coordinators.node.NodeCoordinator"}}
    queue_to_coordinator = {"typescript": "ts"}

Airflow reads the bundle like any other Dag file: ``ts_hello`` shows up in the UI, runs on its schedule,
and ``report`` receives the value ``extract`` returned.

.. _typescript-sdk/dag-definition:

Declaring a Dag in TypeScript
-----------------------------

Tasks and their inputs
~~~~~~~~~~~~~~~~~~~~~~

``dag.task(taskId, handler)`` declares a task and returns a *factory*. Calling the factory places the task in
the Dag and gives it its inputs, so the calls you write are the dependencies:

.. code-block:: typescript

    import { Dag } from "@apache-airflow/ts-sdk";

    const dag = new Dag("ts_etl");

    const extract = dag.task("extract", async (): Promise<number> => 42);
    const transform = dag.task(
      "transform",
      async ({ rows, region }: { rows: number; region: string }) => rows * 2,
    );
    const load = dag.task("load", async ({ total }: { total: number }) => {});

    const extracted = extract();
    const total = transform({ rows: extracted, region: "us" });
    load({ total });

A handler takes one object of named arguments, and a call names each input. An input is either the
reference another task's call returned, which makes this task wait for that task and receive its value, or a
literal JSON value such as ``"us"``. A task with no arguments is called with none, and a single argument is
named like any other: ``load({ total })``.

The compiler checks every call: an argument left out, a misspelled one, and a literal of the wrong type are
all compile errors.

The argument type can be a named interface, and the handler a function declared anywhere, including in another
module. This is also how a task passes data to the next one:

.. code-block:: typescript

    interface Summary {
      total: number;
      regions: number;
    }

    interface ReportArgs {
      summary: Summary;
      label: string;
    }

    export async function report({ summary, label }: ReportArgs) {
      console.log(`${label}: ${summary.total} rows in ${summary.regions} regions`);
    }

    const summarize = dag.task("summarize", async (): Promise<Summary> => ({ total: 42, regions: 2 }));
    const reportTask = dag.task("report", report);

    reportTask({ summary: summarize(), label: "nightly" });

``report`` receives the object ``summarize`` returned as ``summary``, and the literal ``"nightly"`` as
``label``. Values move between tasks as XComs, so a task returns data JSON can hold (see
:ref:`typescript-sdk/types`). A task that returns ``undefined`` or ``null`` pushes no XCom, as a Python task that
returns ``None`` pushes none.

A few rules keep the graph honest:

* Every task is called exactly once. A task that is never called fails when the Dag is read, so none is left
  out of the graph by accident.
* A reference has to be the input itself. One placed inside an array or an object is treated as a literal and
  draws no dependency.

Task ids
~~~~~~~~

The task id may be left out, in which case it is the handler's function name:

.. code-block:: typescript

    const extract = dag.task(async function extract(): Promise<number> {
      return 42;
    });

``airflow-ts-pack`` keeps function names, so building the bundle never renames a task. A handler with no name
of its own, such as an arrow function written inline, needs an id: pass it first, or set ``taskId`` in the
task's options. Give it in one place only.

A task id you write is made of letters, digits, dashes and underscores.

Dag and task options
~~~~~~~~~~~~~~~~~~~~

``new Dag`` and ``dag.task`` both take a trailing object of Airflow options. The fields are Airflow's own,
spelled in camelCase, and a misspelled one is a compile error:

.. code-block:: typescript

    const dag = new Dag("ts_etl", {
      schedule: "@daily",
      catchup: false,
      tags: ["etl"],
      queue: "typescript",
    });

    const load = dag.task("load", loadRows, { retries: 2, retryDelay: 30 });

``schedule`` accepts ``@once``, ``@continuous``, a cron expression, or a cron preset such as ``@daily``. Leave
it out for a Dag that only runs when triggered. A cron schedule runs in UTC. Airflow builds the timetable as it
does for a Python Dag, so ``[scheduler] create_cron_data_intervals`` applies to it.

To read a cron expression in another timezone, or to use a timetable a string cannot name, pass a builder from
``@apache-airflow/ts-sdk/schedules``:

.. code-block:: typescript

    import * as schedules from "@apache-airflow/ts-sdk/schedules";

    const dag = new Dag("ts_report", {
      schedule: schedules.cron("0 3 * * *", "Europe/Amsterdam", { interval: 3600 }),
    });

The builders are ``cron``, ``cronDataInterval``, ``multipleCron``, ``cronPartition``, ``delta``,
``deltaDataInterval``, ``events``, ``once``, ``continuous``, ``none`` and ``partitionedAtRuntime``. Each builds
the Airflow timetable of the same name and takes its options by their Python names in camel case. Durations are
seconds. ``events`` takes ``Date`` values or ISO 8601 strings with an offset, and sorts them.

``asset``, ``assetOrTime``, ``assetAndTime`` and ``partitionedAsset`` schedule a Dag on assets (see
:ref:`typescript-sdk/assets`). ``timetableRef`` from ``@apache-airflow/ts-sdk/python`` names a timetable that a plugin
registers (see :ref:`typescript-sdk/assets-plugins`).

Every task of the Dag runs on the Node.js coordinator, so it needs a queue that
:ref:`queue_to_coordinator <typescript-sdk/coordinator-config>` sends there. Set ``queue`` once on the Dag and
each task inherits it. A task's own ``queue`` wins over the Dag's. A ``queue`` that is set cannot be blank.

A Dag also takes ``ownerLinks``, ``accessControl``, ``allowedRunTypes`` and ``rerunWithLatestVersion``, and a task
takes ``executorConfig``. They match Python's ``owner_links``, ``access_control``, ``allowed_run_types``,
``rerun_with_latest_version`` and ``executor_config``:

.. code-block:: typescript

    const dag = new Dag("report", {
      ownerLinks: { jason: "https://example.com/jason" },
      allowedRunTypes: ["manual", "scheduled"],
      accessControl: { viewers: { DAGs: ["can_read"] } },
    });

    dag.task("export", exportRows, { executorConfig: { KubernetesExecutor: { image: "worker:2" } } });

``allowedRunTypes`` lists the run types Airflow accepts, such as ``scheduled``, ``manual`` and ``backfill``, and
rejects a Dag run of any other. An empty list accepts all of them. ``accessControl`` gives each role a list of
permissions per resource. Airflow reads it only when the FAB auth manager is configured, as it does for a Python Dag.
``executorConfig`` is read by the executor that runs the task.

.. _typescript-sdk/params:

Params
~~~~~~

Declare ``params`` on the Dag, on a task, or on both. They fill the trigger form, and Airflow checks the
``conf`` of a new Dag run against the Dag's params:

.. code-block:: typescript

    interface ReportParams {
      region: "us" | "eu";
      days: number;
      owner: string;
    }

    const dag = new Dag("report", {
      params: {
        region: { value: "us", schema: { enum: ["us", "eu"] } },
        days: { value: 7, description: "Days to report", schema: { type: "integer", minimum: 1 } },
        owner: { required: true, schema: { type: "string" } },
      },
    });

    dag.task(
      "report",
      async () => {
        const { region, days, owner } = getParams<ReportParams>();
      },
      { params: { dryRun: { value: false } } },
    );

A param has a ``value``, where ``null`` is a default like any other, or ``required: true``, which means the Dag
run's ``conf`` has to supply it. A Dag with a ``schedule`` cannot have a required param, since a scheduled run has no
``conf``. ``schema`` takes JSON Schema keys such as ``type``, ``enum`` and ``minimum``. A task sees the Dag's params
and its own, and a task param with the Dag's name replaces it for that task.

``getParams()``, or ``getContext().ti.params``, returns the values the task starts with. The worker puts the Dag run's
``conf`` on top when :ref:`[core] dag_run_conf_overrides_params <config:core__dag_run_conf_overrides_params>` is on,
and checks each value against its schema. A value that fails its schema, or a required param with no value, fails the
task before the handler runs. A ``TaskHandler`` of a Python Dag gets the params of the Dag and of its ``@task.stub``,
under the names Python gave them.

Order-only dependencies
~~~~~~~~~~~~~~~~~~~~~~~

When a task only has to run after another, without receiving its value, draw the dependency between the
references with ``before`` and ``after``, the TypeScript spelling of Python's ``>>`` and ``<<``:

.. code-block:: typescript

    const loaded = load({ total });
    const cleaned = cleanup();

    loaded.before(cleaned);                // loaded >> cleaned
    cleaned.after(loaded, extracted);      // [loaded, extracted] >> cleaned

Both take any number of references, and drawing a dependency that already exists changes nothing. Each returns
the reference it was called on, so ``loaded.before(cleaned).before(notified)`` draws both from ``loaded``.

Pass a value as an input when the downstream task needs it, and use ``before`` or ``after`` when it only needs
to run in order.

To label an edge the way Python's ``Label`` does, pass ``Label.of(text).on(reference)`` to ``before`` or
``after``. The text comes before the reference. That way the text sits between the two tasks of the edge in
the code, just as the label sits between them in the graph:

.. code-block:: typescript

    import { Label } from "@apache-airflow/ts-sdk";

    checked.before(Label.of("rows found").on(processed), Label.of("no rows").on(notified));
    cleaned.after(Label.of("always").on(loaded));      // loaded >> Label("always") >> cleaned

``on`` also takes several references and puts the same label on the edge to or from each of them:

.. code-block:: typescript

    // loaded >> Label("forks") >> [reportedEmpty, notified]
    loaded.before(Label.of("forks").on(reportedEmpty, notified));

Pass the value that ``on`` returns only to ``before`` or ``after``. Calling ``before`` or ``after`` on that
value throws an error. Redrawing an existing edge, including one an input drew, labels it. That is also how
to label the branches of ``dag.if`` or ``dag.switch`` (see below):

.. code-block:: typescript

    const rowCheck = dag.if(hasRows, { total });
    rowCheck.then(loaded).else(reportedEmpty);
    rowCheck.before(Label.of("rows found").on(loaded), Label.of("no rows").on(reportedEmpty));

Task groups
~~~~~~~~~~~

``dag.taskGroup(groupId)`` opens a group with the same ``task``, ``taskGroup``, ``if`` and ``switch`` methods
as the Dag. Every id declared in it is prefixed with the group's, as in Python:

.. code-block:: typescript

    const staging = dag.taskGroup("staging");
    const staged = staging.task("stage_rows", stageRows)();          // task id "staging.stage_rows"
    staging.taskGroup("checks").task("nulls", checkNulls)();         // task id "staging.checks.nulls"

    staging.before(loaded);                                          // staging >> loaded

A group takes ``before`` and ``after`` too, which orders the whole group against a task or another group.

Tasks and groups share one id namespace, so a Dag cannot hold both a task and a group called ``staging``. The
``.`` is added by the group, so an id you write cannot contain one.

Pass ``{ prefixGroupId: false }`` to keep the ids declared in a group as written, as ``prefix_group_id=False``
does in Python; they then have to be unique across the Dag. A group id is made of letters, digits, dashes and
underscores, and is at most 200 characters.

The same object takes the other options of Python's ``TaskGroup``: ``groupDisplayName``, ``tooltip``, ``docMd``,
``uiColor`` and ``uiFgColor``, each a string the UI shows as it does for a Python group.

.. code-block:: typescript

    const transform = dag.taskGroup("transform", {
      groupDisplayName: "Transform",
      tooltip: "cleans the rows",
      uiColor: "#f0f0f0",
    });

Setup and teardown tasks
~~~~~~~~~~~~~~~~~~~~~~~~

``dag.setup`` and ``dag.teardown`` declare the tasks that Python declares with ``@setup`` and ``@teardown``.
They take the arguments of ``dag.task`` and return the same factory. A setup prepares something the work
needs. A teardown cleans it up, and runs even when the work failed:

.. code-block:: typescript

    const createCluster = dag.setup("create_cluster", async (): Promise<string> => startCluster());
    const runQuery = dag.task("run_query", async ({ clusterId }: { clusterId: string }) => query(clusterId));
    const deleteCluster = dag.teardown(
      "delete_cluster",
      async ({ clusterId }: { clusterId: string }) => stopCluster(clusterId),
      { onFailureFailDagrun: true },
    );

    const clusterId = createCluster();
    const queried = runQuery({ clusterId });
    deleteCluster({ clusterId }).after(queried);

This is Python's ``create_cluster >> run_query >> delete_cluster.as_teardown(setups=create_cluster)``. A
teardown belongs to the setups upstream of it, so reading a setup's result, or running ``after`` it, is all the
pairing takes.

A teardown runs once its upstream tasks are done, as long as its setup succeeded. It always uses the
``all_done_setup_success`` trigger rule, so setting ``triggerRule`` on one is an error. A failed teardown does
not fail the Dag run unless ``onFailureFailDagrun`` is ``true``, and only a teardown may set it.

The Dag processor rejects a Dag in which a task after a setup, other than a teardown, uses a trigger rule other
than ``all_success``, or in which a setup or teardown sits inside a loop. A setup or teardown cannot be mapped.
A task group takes ``setup`` and ``teardown`` too, and prefixes their ids as it does for ``task``. A task that
runs after a group, as in ``group.before(report)``, does not wait for the group's teardowns. It follows the
last tasks of the group that are not teardowns, as in Python.

A Python Dag with stub TaskHandler marks the roles in Python, with ``@setup`` and ``@teardown`` over
``@task.stub``. Its TypeScript handlers do not change.

Conditional branching
~~~~~~~~~~~~~~~~~~~~~

``dag.if`` declares a task from a handler that returns a boolean, and names the task each outcome runs:

.. code-block:: typescript

    async function hasRows({ total }: { total: number }): Promise<boolean> {
      return total > 0;
    }

    dag.if(hasRows, { total }).then(loaded).else(reportedEmpty);

Its inputs come second, and an optional third argument takes task options, such as ``taskId``; the id is
otherwise the handler's name. The compiler checks that the handler returns a boolean. ``else`` is optional:
without it, the ``then`` task is skipped when the condition is false.

The tasks a condition guards take no input from it. To use a value the condition computed, read it with
``getClient().getXCom``.

The side not taken is skipped, and stays skipped if it is cleared later. Only the tasks named here are
skipped, so a task that both sides lead to still runs. This differs from Python's ``@task.branch``, which
skips every direct downstream task it did not choose.

Multi-way branching
~~~~~~~~~~~~~~~~~~~

``dag.switch`` declares a task from a handler that returns the reference of the task to run, and lists the
candidates:

.. code-block:: typescript

    const daily = publishDaily();
    const weekly = publishWeekly();

    async function pickCadence() {
      const cadence = await getClient().getVariable("cadence");
      return cadence === "weekly" ? weekly : daily;
    }

    dag.switch(pickCadence).case(daily).case(weekly);

It takes inputs and options as ``dag.if`` does. A case is a task reference, so the compiler checks it exists,
and renaming a handler cannot silently change which task runs. The deciding task's value is the id of the
task it chose.

Exactly one case runs, and there is no default: a decider that returns anything else fails, naming what it
returned and what it could have returned. To run several tasks together on one outcome, put them behind a
single task, or give each its own ``dag.if``.

Task loops
~~~~~~~~~~

``loop`` runs a task group again and again, up to ``maxIterations``, until its handler says stop. The handler
runs after every iteration as the loop's gate task, and ``getLoop()`` gives a task its iteration and the
previous iteration's result:

.. code-block:: typescript

    import { getLoop, type LoopDecision, type XComSequence } from "@apache-airflow/ts-sdk";

    type Metrics = { estimate: number; error: number };

    const refine = dag.taskGroup("refine");

    const improve = refine.task("improve", async () => {
      const loop = await getLoop();
      const estimate = loop.getPrevious<Metrics>()?.estimate ?? 1.0;
      return (estimate + 2.0 / estimate) / 2.0;
    });
    const evaluate = refine.task("evaluate", ({ estimate }: { estimate: number }) => ({
      estimate,
      error: Math.abs(estimate * estimate - 2),
    }));

    async function accurateEnough({ result }: { result: Metrics }): Promise<LoopDecision> {
      return { stop: result.error < 1e-6, reason: `error ${result.error.toExponential(1)}` };
    }

    const report = dag.task("report", async ({ history }: { history: XComSequence<Metrics> }) => {
      console.log(`settled after ${await history.length()} iterations`);
    });
    const cleanup = dag.task("cleanup", () => {});

    const estimate = improve();
    const evaluated = evaluate({ estimate });
    const refinement = refine.loop(accurateEnough, { result: evaluated }, { maxIterations: 10 });

    report({ history: refinement.all(evaluated) });   // every iteration's Metrics, as an XComSequence
    refinement.before(cleanup());                     // after the whole loop

Without a handler, ``poll.loop({ maxIterations: 3 })`` runs the group a fixed number of times. A task outside
the loop reads a body task's output through the loop's ``all()``, which gives every iteration's value as an
``XComSequence``. See :ref:`loops-and-mapped-tasks` for when to use a loop. The API reference for
`loop <https://airflow.apache.org/docs/ts-sdk/stable/module/authoring/taskgroupref/#loop>`__,
`LoopRef <https://airflow.apache.org/docs/ts-sdk/stable/module/authoring/loopref/>`__,
`getLoop <https://airflow.apache.org/docs/ts-sdk/stable/module/authoring/getloop/>`__ and
`XComSequence <https://airflow.apache.org/docs/ts-sdk/stable/module/authoring/xcomsequence/>`__ lists the rules
a loop follows.

.. _typescript-sdk/mapping:

Mapping a task
~~~~~~~~~~~~~~

``expand`` runs a task once for each element of what it is given, and Airflow decides how many instances that
is when the upstream task has finished. ``partial`` sets the arguments every instance shares:

.. code-block:: typescript

    import { getClient, SkipError, type XComSequence } from "@apache-airflow/ts-sdk";

    const files = dag.task("list_files", async (): Promise<string[]> => [" a.csv", "bb.csv ", "c.csv"])();

    const sizes = dag
      .task("measure", async ({ path, bucket }: { path: string; bucket: string }) => {
        await getClient().setRenderedMapIndex(path);
        return path.length + bucket.length;
      })
      .partial({ bucket: "raw" })
      .expand({
        path: files.map((path) => {
          if (path === "c.csv") throw new SkipError("c.csv is not wanted");
          return path.trim();
        }),
      });

    dag.task("summarize", async ({ sizes }: { sizes: XComSequence<number> }) => sizes.length())({ sizes });

``expand`` takes one source for each argument it expands: an array, an object (whose elements are
``[key, value]`` pairs), or the reference of a task that returns one. Several arguments give every combination.
``expandKwargs`` takes a list of objects, or the reference of a task that returns one, and each object holds the
arguments of one instance.

A source can be reshaped before it is used:

* ``map(fn)`` changes each element. The function is synchronous, and ``map`` is always the last call on a
  source. Throwing a ``SkipError`` from it skips that instance.
* ``zip(other, ...)`` pairs elements by position, and stops at the shortest source unless you pass
  ``{ padding: value }`` as the last argument. ``concat(other, ...)`` joins sources of the same element type.
  You can zip a ``concat`` result, or concatenate a ``zip`` result with sources whose elements are the same
  pairs. A ``zip`` cannot go inside another ``zip``, so a ``concat`` that holds a ``zip`` cannot be zipped.

A task that takes a mapped task's reference as an input argument typed ``XComSequence<T>`` runs once, after
every instance, and reads the results in map-index order, as ``sizes`` does above. It fetches values only as the
handler reads them. An element can be ``null``. An upstream task that returns nothing, or a value with no
elements such as a string, fails.

In the handler, ``getContext().ti.mapIndex`` and ``getContext().ti.expandedTiCount`` tell an instance where it
is in the expansion. ``getClient().setRenderedMapIndex(label)`` names the instance in the UI. A handler that
throws ``SkipError`` ends its instance as skipped and pushes no XCom.

A task in a loop body can be mapped. It expands again in every iteration, over a task of the same loop or over a
task outside it. A task outside the loop reads every instance of every iteration through the loop's ``all()``,
ordered by iteration and then by map index:

.. code-block:: typescript

    const rounds = dag.taskGroup("rounds");
    const produce = rounds.task("produce", async (): Promise<number[]> => [1, 10])();
    const double = rounds.task("double", async ({ n }: { n: number }) => n * 2).expand({ n: produce });
    const loop = rounds.loop({ maxIterations: 3 });

    dag.task("collect", async ({ values }: { values: XComSequence<number> }) => values.length())({
      values: loop.all(double),   // six values: the two instances of iteration 1, then of 2, then of 3
    });

When a mapped task ends the loop body, ``getLoop().getPrevious()`` and the ``until`` handler receive that
iteration's instances as an ``XComSequence``. A task outside the loop cannot expand over a body task, and it cannot
take a mapped body task without ``all()``. The Dag fails to load in both cases.

Some mappings are not available yet:

* A task group cannot be expanded, because it takes no inputs. A task inside one can be.
* ``triggerDagRun``, ``dag.if`` and ``dag.switch`` take no ``expand``.
* A task with ``triggerRule: "always"`` cannot expand over an upstream task, because the upstream task may fail
  and leave nothing to expand over. The Dag fails to load.
* ``mapIndexTemplate`` is not an option, because Airflow does not render Jinja for TypeScript. Use
  ``setRenderedMapIndex``.

.. _typescript-sdk/dag-result:

Returning a result from the Dag
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Set ``returnsDagResult`` on a task to make its return value the Dag run's result. The
``GET /api/v2/dags/{dag_id}/dagRuns/{run_id}/wait?interval=1`` API then returns it under the task id, as it does
for a Python :ref:`Dag result <dag-result>`:

.. code-block:: typescript

    const extract = dag.task("extract", async (): Promise<number[]> => [3, 5, 8])();

    dag.task("total", async ({ rows }: { rows: number[] }) => rows.reduce((a, b) => a + b, 0), {
      returnsDagResult: true,
    })({ rows: extract });

.. code-block:: json

    {"state": "success", "results": {"total": 16}}

Any number of tasks can be a result, and a mapped result task gives a list with one value per instance. Only the
return value is part of the result, so a value a task writes with ``getClient().setXCom`` is not returned.

A result task cannot sit inside a task loop, and it cannot set ``doXcomPush`` to ``false``, because it would
have nothing to return. The Dag fails to load in both cases.

For a Python Dag, put ``@result`` above ``@task.stub``. The handler does not change; it returns the value as
any task does.

.. code-block:: python

    from airflow.sdk import result, task


    @result
    @task.stub(queue="typescript")
    def summarize(): ...

Triggering another Dag
~~~~~~~~~~~~~~~~~~~~~~

``triggerDagRun`` makes a task that starts a run of another Dag. Pass it to ``dag.task`` in place of a handler:

.. code-block:: typescript

    import { triggerDagRun } from "@apache-airflow/ts-sdk";

    const triggered = dag.task(
      "trigger_downstream",
      triggerDagRun({ dagId: "downstream_etl", conf: { source: "ts_etl" }, waitForCompletion: true }),
    )();

    triggered.after(loaded);

The task has no handler to take an id from, so it needs one, and it takes no inputs. ``triggerDagRun`` takes
the options of Python's ``TriggerDagRunOperator``, such as ``conf``, ``waitForCompletion``, ``deferrable``,
``pokeInterval``, ``allowedStates`` and ``failedStates``. Values are sent as written, so Jinja in ``conf`` is
not rendered.

The task runs on Node.js like the Dag's other tasks, and inherits the Dag's ``queue``. With ``deferrable``, it
waits in the triggerer, which needs the standard provider installed.

.. _typescript-sdk/operators:

Writing a task as an operator class
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Write an operator class when a task needs setup before its work, cleanup after it, or state shared between the two.
The class extends ``BaseOperator``, and ``defineProviderOperator`` declares it under the module and class name of its
Python counterpart:

.. code-block:: typescript

    import { BaseOperator, defineProviderOperator, getClient } from "@apache-airflow/ts-sdk";

    interface ScaleArgs {
      readonly base: number;
      readonly factor: number;
    }

    class Scale extends BaseOperator<ScaleArgs, number> {
      private startedAt = 0;

      preExecute() {
        this.startedAt = Date.now();
      }

      execute({ base, factor }: ScaleArgs) {
        return base * factor;
      }

      async postExecute() {
        await getClient().setVariable("scale_ms", String(Date.now() - this.startedAt));
      }
    }

    const ScaleOperator = defineProviderOperator<ScaleArgs, number>(
      {
        module: "my_company.operators",
        className: "ScaleOperator",
        params: { base: { name: "base", required: true }, factor: { name: "factor", required: true } },
      },
      Scale,
    );

    const produced = dag.task("produce", () => 3)();
    dag.task("scale", ScaleOperator({ base: produced, factor: 7 }))();

The call takes the task's arguments, each a value or the result of an upstream task, which draws an edge as a task's
input does. The factory that ``dag.task`` returns takes none. Options such as ``retries``, ``queue`` and
``executionTimeout`` go in the third argument of ``dag.task``, and the task needs an id. ``params`` gives each
argument its Python name and says which ones are required. Set ``format`` to ``"date-time"`` for an argument that takes
a ``Date``, and the hooks get a ``Date``. A call that misses a required argument, or names one the class does not
declare, throws when the Dag is loaded.

List the Python names of the arguments that take Jinja templates in ``templateFields``. The Dag declares them as the
task's ``template_fields``, and the runtime renders them after binding and before ``preExecute``, so every hook gets
the rendered value:

.. code-block:: typescript

    dag.task("echo", EchoOperator({ message: "run={{ run_id }}" }))();

Python renders the templates with the context of a Python task, such as ``run_id``, ``ds``, ``logical_date``, ``ti``,
``var`` and ``conn``, and the Rendered Templates tab of the task instance shows the result. Only an argument the call
passes as a value is rendered, and only if it is a string, or an array or object that holds one. The output of an
upstream task is passed as it is. The Dag's ``params`` defaults, ``template_ext`` files and macros defined on the Dag
are not available. A template that fails to render fails the task, or retries it, before ``preExecute`` runs.

The runtime creates one instance for each task run and calls ``preExecute``, ``execute`` and ``postExecute`` in that
order. Only ``execute`` is required. Each hook takes the task's arguments, reads the context with ``getContext()``
and the client with ``getClient()``, and shares state with the others through instance fields. Only ``execute`` runs
under ``executionTimeout``, and ``postExecute`` gets no result. An error in any hook fails the task, or retries it,
and pushes no XCom. Otherwise the result of ``execute`` is pushed as ``return_value`` after ``postExecute``, unless
it is ``undefined`` or ``null``.

Add ``onKill()`` to cancel work that ``execute`` started elsewhere, such as a remote job. The runtime calls it once
when Airflow stops the task or its ``executionTimeout`` passes, after ``getContext().signal`` is aborted and while
``execute`` may still be running, so it can read what ``execute`` stored in instance fields. It does not run when the
task finishes or fails on its own. The task reports its result after ``onKill`` returns, so keep it within
:ref:`[core] killed_task_cleanup_time <config:core__killed_task_cleanup_time>`, or Airflow kills the process. An error
from ``onKill`` is logged and does not change how the task ends.

A task function runs through the same steps, without these hooks.

Using an operator that Python implements
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Leave out the class to use an operator of a Python provider. The Dag only names the Python class and its arguments, and
a Python worker builds and runs the operator. The packages in :ref:`typescript-sdk/providers` declare the operators of
the ``amazon`` and ``common.ai`` providers this way, so write the declaration yourself only for another operator:

.. code-block:: typescript

    const S3CreateObjectOperator = defineProviderOperator<{ s3Key: string; data: string; expiresAt?: Date }>({
      module: "airflow.providers.amazon.aws.operators.s3",
      className: "S3CreateObjectOperator",
      params: {
        s3Key: { name: "s3_key", required: true },
        data: { name: "data", required: true },
        expiresAt: { name: "expires_at", format: "date-time" },
      },
      templateFields: ["s3_key", "data"],
    });

    const report = dag.task("build_report", async () => JSON.stringify({ total: 120 }))();
    dag.task("write_report", S3CreateObjectOperator({ s3Key: "runs/{{ run_id }}.json", data: report }))();

The task takes ``[operators] default_queue`` instead of the Dag's ``queue``, so it needs a worker that serves that queue
and has the provider installed. Only an argument listed in ``templateFields`` takes the result of another task.
Set ``format`` to ``"date-time"`` for an argument that takes a ``Date``, or to ``"duration-seconds"`` for one that
takes a number of seconds for a Python ``timedelta``. The task cannot be mapped, and ``dag.task`` rejects
``doXcomPush`` and ``returnsDagResult`` for it, because the Python worker does not apply them.

A complete example
~~~~~~~~~~~~~~~~~~

``ts-sdk/example/src/native.ts`` uses all of the above in one Dag: a task group, a fan-in, a condition, a
multi-way branch, order-only dependencies and a triggered Dag run.

.. _typescript-sdk/stub-tasks:

Implementing stub tasks of a Python Dag
---------------------------------------

Here a Python Dag declares the tasks and their dependencies, and TypeScript implements some of them. Use it
when the Dag needs something a TypeScript Dag cannot express yet (see :ref:`typescript-sdk/limitations`), or to
mix Python and TypeScript tasks in one Dag.

The Python Dag
~~~~~~~~~~~~~~

.. code-block:: python

    from airflow.sdk import dag, task


    @dag
    def typescript_example():
        @task
        def python_start():
            return "hello from Python"

        @task.stub(queue="typescript")
        def build_message(): ...

        python_start() >> build_message()


    typescript_example()

``@task.stub`` declares a task that is implemented elsewhere, and ``queue`` sends it to the Node.js
coordinator.

The TypeScript side
~~~~~~~~~~~~~~~~~~~

Create a ``TaskHandler`` per stub task, naming the ``dag_id`` and ``task_id`` it implements, and register them
on a ``Bundle``:

.. code-block:: typescript

    import { Bundle, getClient, TaskHandler } from "@apache-airflow/ts-sdk";

    export async function buildMessage() {
      const client = getClient();
      const upstream = await client.getXCom<string>({ taskId: "python_start" });
      const greeting = await client.getVariable("typescript_example_greeting");
      return `${greeting ?? "hello from TypeScript"}; upstream=${upstream ?? "missing"}`;
    }

    const bundle = new Bundle();
    bundle.register(new TaskHandler("typescript_example", "build_message", buildMessage));
    await bundle.serve();

The ``taskId`` must match the stub's task id, including any task group prefix.

``register`` takes any number of task handlers and Dags, so one bundle can implement the tasks of several
Python Dags and declare Dags of its own. A task left out of the bundle is marked removed when it runs.

Nothing connects to Airflow until ``bundle.serve()``, so a unit test can build a bundle and call a handler
through ``bundle.getTaskHandler(dagId, taskId)`` without running Airflow.

A stub task can list assets as ``inlets`` and ``outlets``. See :ref:`typescript-sdk/assets-stub`.

TaskFlow arguments
~~~~~~~~~~~~~~~~~~

A Python Dag that calls a stub task TaskFlow-style passes those arguments to the handler, which destructures
them by name:

.. code-block:: python

    @task.stub(queue="typescript")
    def transform(region_code: str, threshold: float, dry_run: bool = False): ...


    transform("uk", 0.75)

.. code-block:: typescript

    interface TransformArgs {
      regionCode: string;
      threshold: number;
      dryRun: boolean;
    }

    export async function transform({ regionCode, threshold, dryRun }: TransformArgs) {
      // ...
    }

Names match ignoring case and underscores, so ``region_code`` reaches ``regionCode`` and ``s3_uri`` reaches
``s3Uri`` with nothing declared on either side. The Go SDK matches names the same way. An argument the call
leaves at its default arrives with the default's value.

A name the handler reads that the call did not pass is logged rather than raised, naming what the handler
asked for and what the call delivered. Two Python names that match the same TypeScript name fail the task.

An argument filled from another task, as in ``transform(extract(), "uk")``, arrives as that task's value. An
upstream task that produced no value fails the task, naming the argument and the task; one that returned
``None`` delivers ``null``.

A Python ``int`` larger than a JavaScript number holds exactly (beyond ±9007199254740991) is refused, so pass
such a value as a string.

Renaming an argument
~~~~~~~~~~~~~~~~~~~~

``withArgNames`` maps a handler's name to a different Python name, for when the two cannot match on their own:
a clearer word than the Dag chose, or a TypeScript reserved word such as ``enum``. The map comes first, the
handler second:

.. code-block:: typescript

    interface ReportArgs {
      summary: Summary;
      label: string; // the Python call passes this as `run_label`
    }

    const report = withArgNames({ label: "run_label" }, async ({ summary, label }: ReportArgs) => {
      // ...
    });

    bundle.register(new TaskHandler("etl", "report", report));

Every name the map does not mention still matches as usual, so ``withArgNames`` should be rare. The map's keys
are checked against the handler's argument type, so ``{ labl: "run_label" }`` is a compile error.

.. note::

  A dependency drawn with ``>>`` in the Python Dag orders the tasks and passes nothing. To read a value the
  call did not pass, use ``getClient().getXCom``.

Mapped stub tasks
~~~~~~~~~~~~~~~~~

A stub task can be mapped with Python's ``expand``, ``partial`` and ``expand_kwargs``, including ``map()``,
``zip()`` and ``concat()`` on the source:

.. code-block:: python

    @task.stub(queue="typescript")
    def load(path: str, bucket: str = "raw"): ...


    load.expand_kwargs(regions.map(to_kwargs))

The handler is the one a task that is not mapped has. Each instance calls it with its own arguments, finished
before the handler starts, so a ``map()`` function written in Python has already run. An instance that a
``map()`` function skips ends as skipped, and its handler does not run. A stub task that takes a mapped task
as an argument gets an ``XComSequence`` of every instance's result, and ``setRenderedMapIndex`` and
``getContext().ti.expandedTiCount`` work as they do in a Dag definition.

Writing tasks
-------------

A handler is an ordinary, usually ``async``, function. It works the same in both ways of using the SDK.

Three functions give it what it needs while it runs:

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - Function
     - Returns
   * - ``getContext()``
     - The task's context (a ``TaskContext``), which is read-only: ``ti``, ``dagRun`` and ``signal``,
       an ``AbortSignal`` that fires when Airflow stops the task or its ``executionTimeout`` passes.
       ``ti`` (a ``TaskInstance``) holds ``taskId`` (including any task group prefix), ``mapIndex`` (``-1`` for an
       unmapped task), ``expandedTiCount`` (how many instances the mapped task has, ``null`` for an unmapped task),
       ``tryNumber``, ``taskRescheduleCount`` (how many times the task instance was rescheduled, ``0`` on its
       first run), ``maxTries``, ``startDate`` (a ``Date``), ``params`` and ``dagRun``. ``ti.dagId``
       and ``ti.runId`` are shortcuts for the same fields of ``dagRun``.
       ``dagRun`` (a ``DagRun``, the same object as ``ti.dagRun``) holds the Dag run's ``dagId``, ``runId``,
       ``logicalDate``, ``dataIntervalStart``, ``dataIntervalEnd``, ``startDate`` and ``partitionDate`` (each a
       ``Date``, ``null`` when the run has none), ``runAfter`` (a ``Date``, set even when the run has no logical date),
       ``runType`` (such as ``"scheduled"`` or ``"manual"``), ``conf`` (``{}`` when the run has none),
       ``clearNumber`` (``0`` for a run that was never cleared), ``partitionKey``, ``triggeringUserName`` and ``note``
       (each ``null`` when the run has none). ``note`` is the Dag run's note as the task started, so it does not show a
       note set afterwards.
       ``outletEvents(asset)`` and ``triggeringAssetEvents(asset)`` record and read asset events (see
       :ref:`typescript-sdk/assets`).
       Pass ``signal`` to ``fetch()``, timers, or any other API that accepts one, so the task can stop cleanly.
       ``getContext<T>()`` types ``dagRun.conf`` as ``T``, as ``getXCom<T>`` does for an XCom value.
   * - ``getParams<T>()``
     - The task's resolved params, the same object as ``getContext().ti.params``, typed as ``T``. See
       :ref:`typescript-sdk/params`.
   * - ``getClient()``
     - A ``TaskClient`` for Airflow Variables, Connections, XComs, the previous successful Dag run, the Dag run note,
       the task state store, and the events and state store of an asset.

Both work anywhere inside the handler's call, including helper functions and code after an ``await``, and
throw outside it. Await everything the handler starts: work still running after the handler returns runs
after Airflow has recorded the task's result.

A value the handler returns becomes the task's ``return_value`` XCom, as with Python's ``@task``, and is what a
downstream task receives. A handler that returns ``undefined`` or ``null`` pushes nothing, as a Python task that
returns ``None`` pushes nothing. A task that sets ``doXcomPush: false`` pushes no ``return_value``. An uncaught
exception or a rejected promise fails the task, and retries it if the task has retries.

When a task's ``executionTimeout`` passes, ``signal`` is aborted with a ``TaskTimeoutError`` as its ``reason``. The
handler then has until Airflow sends SIGTERM,
:ref:`[core] killed_task_cleanup_time <config:core__killed_task_cleanup_time>` after the timeout, to finish. When it
finishes, or at the SIGTERM, the task fails with the timeout, even if the handler returned a value, and retries if it
has retries. The process then exits, so any work still running stops with it. A handler that never yields to the
event loop, such as one stuck in a synchronous loop, cannot see the signal or the SIGTERM; Airflow kills its process
``[core] killed_task_cleanup_time`` after the SIGTERM.

The ``TaskClient``
~~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Method
     - Description
   * - ``getVariable(key)``
     - The Variable as a string, or ``null`` when it does not exist.
   * - ``getVariableOrThrow(key)``
     - Same, but throws ``VariableNotFoundError``, like Python's ``Variable.get`` without a default.
   * - ``setVariable(key, value, description?)``
     - Stores a Variable, replacing any existing value. Values are strings, so serialize structured data, for
       example with ``JSON.stringify``.
   * - ``deleteVariable(key)``
     - Removes a Variable.
   * - ``getConnection(connId)``
     - A ``ConnectionResult`` with ``id`` and ``type``, plus ``host``, ``schema``, ``login``, ``password``,
       ``port`` and ``extra``, each of which may be missing or ``null``. ``null`` when the connection does not
       exist.
   * - ``getConnectionOrThrow(connId)``
     - Same, but throws ``ConnectionNotFoundError``, like Python's ``BaseHook.get_connection``.
   * - ``getXCom<T>({ taskId, ... })``
     - The XCom value ``taskId`` pushed, or ``null`` when it does not exist. ``key`` defaults to
       ``return_value``, and ``dagId`` and ``runId`` to the current task's. For a mapped task, it is the values
       of all its instances in an array ordered by map index; pass ``mapIndex`` to read one instance. A map
       index that selects no task instance reads ``null``. See :ref:`typescript-sdk/types`.
   * - ``setXCom({ value, ... })``
     - Publishes an XCom value. ``key`` defaults to ``return_value``, and ``dagId``, ``runId`` and ``taskId``
       to the current task's. ``mapIndex`` defaults to the current task's own map index when the target is the
       current task, and to the unmapped value otherwise.
   * - ``getPreviousSuccessfulDagRun()``
     - The latest Dag run of this Dag that succeeded and has an earlier logical date, as an object with
       ``dataIntervalStart``, ``dataIntervalEnd``, ``startDate`` and ``endDate`` (each a ``Date``, or ``null``). It
       replaces Python's ``prev_*_success`` context values. ``null`` when there is none. A run in another state is
       skipped.
   * - ``setDagRunNote(note)``
     - Sets the note of the task's Dag run, replacing the one it has. An empty string removes it. A note holds up to
       1000 characters and is stored without an author.
   * - ``setRenderedMapIndex(label)``
     - Labels the running instance of a mapped task in the UI in place of its map index, as Python's
       ``map_index_template`` does. The label cannot be empty, and the last call wins.
   * - ``taskStateStore``
     - This task instance's key/value store, with ``get<T>(key)``, ``set(key, value, { retention? })``,
       ``delete(key)`` and ``clear()``. See :ref:`typescript-sdk/task-state-store`.
   * - ``inletEvents(asset)``
     - The asset events of an inlet, read with ``query()``, ``first()`` and ``last()``. See
       :ref:`typescript-sdk/assets-read`.
   * - ``assetStateStore(asset)``
     - The key/value store of an asset, with ``get<T>(key)``, ``set(key, value)``, ``delete(key)`` and ``clear()``.
       See :ref:`typescript-sdk/assets-state`.

.. note::

   A value from a secrets backend, such as an ``AIRFLOW_VAR_*`` environment variable, still wins over the
   stored value when the Variable is read back. ``setVariable`` without a description clears the existing
   description, and ``deleteVariable`` succeeds even when the Variable does not exist.

.. _typescript-sdk/task-state-store:

Task state store
----------------

The task state store is a per-task-instance key/value store, scoped to ``dagId``, ``runId``, ``taskId``,
and ``mapIndex`` (but not ``tryNumber``), so a value written by one attempt is still readable by the next.
It survives worker crashes and task retries within the same Dag run, which makes it a good place to record
external job IDs, checkpoints within a task, and progress metadata. See :doc:`/core-concepts/task-state-store`
for the full concept, including the equivalent Python API.

.. code-block:: typescript

    import { getClient, NEVER_EXPIRE } from "@apache-airflow/ts-sdk";

    export async function runSparkJob() {
      const store = getClient().taskStateStore;

      let jobId = await store.get<string>("job_id");
      if (jobId == null) {
        jobId = await submitSparkJob();
        await store.set("job_id", jobId, { retention: NEVER_EXPIRE });
      }

      const result = await waitForSparkJob(jobId);
      await store.delete("job_id");
      return result;
    }

**Retention.** ``retention`` is how long to keep the key, in seconds (see :ref:`typescript-sdk/durations`),
counted from the time of the write:

* A number retains the key for that many seconds from now; ``retention: 0`` expires the key
  immediately.
* ``NEVER_EXPIRE`` (imported from ``@apache-airflow/ts-sdk``) stores the key with no expiry, regardless of
  the deployment default.
* When ``retention`` is omitted the runtime reads ``AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS``,
  which the coordinator sets from ``[state_store] default_retention_days``. A value of ``0`` there means the
  key never expires. This is not the same as ``retention: 0`` above, which expires the key
  immediately.

**Keys** must be non-empty strings of at most 512 characters; they may contain slashes. **Values** must be
JSON-compatible (see :ref:`typescript-sdk/types`), and can never be ``null`` — ``set`` rejects a ``null``
value. ``get`` returns ``null`` only to mean "key not found."

Two behaviors to note:

* ``[workers] state_store_backend`` is not used from TypeScript tasks, so values are always stored inline
  through the Execution API. A key a Python task's custom worker-side backend offloaded reads back from
  TypeScript as that backend's reference marker string, not the original value; a value the backend kept
  in the database reads back as-is.
* ``[state_store] clear_on_success`` removes all of a task instance's state store keys when the task
  succeeds, the same as for Python tasks.

.. _typescript-sdk/resumable-jobs:

Resumable jobs
--------------

A task that submits one external job, such as a Spark application or a cloud batch run, and waits for it loses track
of the job when its worker dies, and the retry submits a second one. ``executeResumable`` keeps the job's ID in the
:ref:`task state store <typescript-sdk/task-state-store>`, so the retry finds the job again. It does what Python's
:class:`~airflow.sdk.ResumableJobMixin` does, and a TypeScript task and a Python task take the same steps. The task
holds its worker slot while it waits for the job. See :ref:`concepts-resumable-tasks` for when a resumable task fits.

Describe the job as an object with six methods, and return what ``executeResumable`` returns from the task:

.. code-block:: typescript

    import { Dag, executeResumable, type ResumableJob } from "@apache-airflow/ts-sdk";

    const dag = new Dag("spark_example");

    const sparkJob: ResumableJob<string, void> = {
      submitJob: () => spark.submit(appSpec),
      getJobStatus: (id) => spark.status(id),
      isJobActive: (status) => status === "SUBMITTED" || status === "RUNNING",
      isJobSucceeded: (status) => status === "FINISHED",
      pollUntilComplete: (id) => spark.waitFor(id),
      getJobResult: async () => undefined,
    };

    dag.task("run_spark", () => executeResumable(sparkJob, { externalIdKey: "spark_app_id" }))();

The job ID can be any JSON value except ``null``. Statuses are the strings the external system returns.
``pollUntilComplete`` returns when the job succeeds and throws when it fails, and it should check
``getContext().signal`` to stop waiting when the task is cancelled or times out. ``getJobResult`` returns the task's
result. The methods take no context argument, so call ``getContext()`` and ``getClient()`` inside them.

An operator class (see :ref:`typescript-sdk/operators`) calls the same helper from ``execute``:

.. code-block:: typescript

    class SparkSubmit extends BaseOperator<void, void> {
      execute() {
        return executeResumable(sparkJob, { externalIdKey: "spark_app_id" });
      }
    }

The first try submits the job, stores its ID, waits for it and returns its result. A retry reads the ID back and calls
``getJobStatus``:

* If ``isJobActive`` accepts the status, it waits for the job and returns its result.
* If ``isJobSucceeded`` accepts the status, it returns the result without waiting.
* For any other status, it resumes the job with ``resumeFailedJob`` when the job defines one and ``resumeOnRetry`` is
  not ``false``. Otherwise it submits a new job and stores its ID.

A ``getJobStatus`` call that throws fails the try, because a guess could start a second job.

Add ``resumeFailedJob(id, status)`` when the external system can continue a failed job from where it stopped, such as a
Databricks run repaired in place. It returns the ID to wait for: the same ID, or a new one when the system resumes under
a new ID, which replaces the stored one. Return ``null`` to submit a new job instead. If it throws, the helper reads the
job's status up to three times, ten seconds apart, in case the resume went through and only the reply was lost. A job
that is running or has succeeded is then waited for, and one that still looks failed is submitted again. If the status
cannot be read, the try fails with the error ``resumeFailedJob`` threw.

``executeResumable`` takes these options:

* ``externalIdKey`` is the state store key that holds the job ID. It defaults to ``"remote_job_id"``. Use a different
  key for each job in a task, and do not rename a key on a deployed task, or the retry loses track of jobs already
  running. ``"__airflow_durable__"`` is reserved, and ``executeResumable`` throws a ``RangeError`` for it.
* ``durable`` defaults to ``true``. With ``false`` the helper only submits the job, waits for it and returns its
  result. It keeps no job ID and no history, so a retry submits the job again.
* ``resumeOnRetry`` defaults to ``true``. With ``false`` a retry never calls ``resumeFailedJob`` and submits a new job.

Each try also records what it did under the ``__airflow_durable__`` key. When a retry reconnects to a running job, uses
the result of a finished one or resumes a failed one, the Logs tab of the task instance shows a banner saying so, as it
does for a Python task. A record that cannot be written is logged and does not fail the task.

Three limits to know:

* The helper reads the task state store of the running task instance, so it works inside a task only. Called anywhere
  else it throws, unless ``durable`` is ``false``.
* A worker that dies after the job is submitted and before its ID is stored leaves nothing to find, so the retry
  submits the job again.
* The ID expires like any other key written without a ``retention``. A ``retryDelay`` longer than the default
  retention can lose it.

.. _typescript-sdk/sensors:

Sensors
-------

A sensor waits for a condition. Write a ``poke`` function that checks it, and Airflow calls it until it reports
done. It behaves as a Python :doc:`sensor </core-concepts/sensors>` does, with the same settings. ``dag.sensor``
declares one in a Dag definition:

.. code-block:: typescript

    const dag = new Dag("reports", { schedule: "@daily" });

    const waitForReport = dag.sensor(
      "wait_for_report",
      async () => ((await exists(reportPath)) ? { done: true, value: reportPath } : false),
      { mode: "reschedule", pokeInterval: 300, timeout: 6 * 3600, retries: 1 },
    )();

    dag.task("load", async ({ path }: { path: string | undefined }) => load(path))({ path: waitForReport });

``poke`` takes the arguments of a task function and returns a boolean, or an object with ``done`` and an optional
``value``. ``true`` and ``{ done: true }`` end the sensor, and ``false`` and ``{ done: false }`` poke again. A
``value`` is pushed as the task's ``return_value``, unless it is ``undefined`` or ``null``. A poke that returns
anything else is an error. The options hold the sensor settings next to the usual task options, such as
``retries``. A group's ``sensor`` works the same way, and its id carries the group prefix.

The settings are the arguments of a Python sensor, in camel case. Durations are seconds.

.. list-table::
   :header-rows: 1
   :widths: 20 15 65

   * - Setting
     - Default
     - Meaning
   * - ``pokeInterval``
     - ``60``
     - Seconds between pokes.
   * - ``timeout``
     - ``[sensors] default_timeout``
     - Seconds from the first run until the sensor fails. The default is
       :ref:`[sensors] default_timeout <config:sensors__default_timeout>`, 7 days unless you changed it.
   * - ``mode``
     - ``"poke"``
     - ``"poke"`` or ``"reschedule"``, as described below.
   * - ``exponentialBackoff``
     - ``false``
     - Wait longer after each poke, up to ``maxWait`` and the time left before ``timeout``.
   * - ``maxWait``
     - none
     - The longest wait between pokes with ``exponentialBackoff``, in seconds.
   * - ``softFail``
     - ``false``
     - Skip the task, in place of failing it, when the sensor times out.
   * - ``neverFail``
     - ``false``
     - Skip the task when a poke throws. It cannot be set with ``softFail``.
   * - ``silentFail``
     - ``false``
     - Log an error a poke throws and poke again, in place of failing the task.

In ``poke`` mode the task keeps its worker slot and sleeps between pokes. In ``reschedule`` mode a poke that is not
done ends the run and frees the slot, and Airflow runs the task again, as a new process, after ``pokeInterval``. A
reschedule-mode sensor keeps nothing in memory between pokes, so read what it needs from the run context, a variable
or an external system. The task instance is ``up_for_reschedule`` between pokes, and
``getContext().ti.taskRescheduleCount`` is the number of reschedules so far. Use ``reschedule`` mode for intervals of
a minute or more, since every poke starts a Node.js process.

``timeout`` counts from the first run in both modes. A sensor that times out fails without a retry, or is skipped
with ``softFail``. A poke can also skip the task by throwing ``SkipError``. Other errors fail the task, or retry it
when it has retries left, unless ``silentFail`` or ``neverFail`` handles them. ``executionTimeout`` bounds each run,
and a run that passes it fails, or retries, even with ``softFail``.

A task of a Python Dag with a ``@task.stub`` becomes a sensor with ``TaskHandler.sensor``. The settings are its
last argument, and a bundle registers it like any other handler:

.. code-block:: typescript

    bundle.register(
      TaskHandler.sensor("reports", "wait_for_report", fileExists, { mode: "reschedule", pokeInterval: 300 }),
    );

The Python Dag keeps the task's other options. Airflow holds a task in ``up_for_reschedule`` until its next poke
time whether or not the Dag marks it as a sensor, so a stub task needs no extra declaration.

Write a class when a sensor needs shared helpers or comes from a package. It extends ``BaseSensor``, writes ``poke``
and may override ``settings()`` for its defaults. ``defineProviderOperator`` declares it as an operator class does
(see :ref:`typescript-sdk/operators`), and the task options of ``dag.task`` take the sensor settings, which win over
``settings()``:

.. code-block:: typescript

    class ReportReady extends BaseSensor<{ path: string }, string> {
      override settings(): SensorSettings {
        return { mode: "reschedule", pokeInterval: 300 };
      }

      async poke({ path }: { path: string }): Promise<PokeResult<string>> {
        return (await exists(path)) ? { done: true, value: path } : false;
      }
    }

    const ReportReadyOperator = defineProviderOperator<{ path: string }, string | undefined>(
      { module: "my_company.sensors", className: "ReportReady", params: { path: { name: "path", required: true } } },
      ReportReady,
    );

    dag.task("wait_for_report", ReportReadyOperator({ path: "/data/report.csv" }), { timeout: 3600 })();

A sensor setting on a task that is not a sensor fails when the Dag is loaded.

A task written in TypeScript cannot defer, so a long wait holds a worker slot. Use ``reschedule`` mode, or split the
work into several tasks. See :ref:`language-sdks/sensors`.

.. _typescript-sdk/object-storage:

Object storage
--------------

``ObjectStoragePath`` reads and writes files and objects, as Python's
:ref:`ObjectStoragePath <concepts:objectstorage>` does. A path is ``scheme://[conn_id@]container/key``, where
``conn_id`` is an Airflow connection. A path with no scheme must be absolute and means ``file``. Building a path
does no I/O, so a Dag definition can build one:

.. code-block:: typescript

    import { Dag, ObjectStoragePath } from "@apache-airflow/ts-sdk";

    const base = new ObjectStoragePath("s3://aws_default@airflow-tutorial-data/");

    const dag = new Dag("air_quality", { schedule: "@daily", queue: "typescript" });

    const save = dag.task("save", async (): Promise<ObjectStoragePath> => {
      const path = base.join("air_quality.json");
      await path.writeText(JSON.stringify({ pm25: 12 }));
      return path;
    });

    save();

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Member
     - Description
   * - ``protocol``, ``connId``, ``container``, ``key``, ``storageOptions``
     - The parts of the path. ``key`` has no leading slash. A ``file`` or ``memory`` path has no ``container``, and
       its ``key`` is the whole path.
   * - ``name``, ``parent``, ``join(...parts)``
     - The last segment, the path one segment up, and the path below this one. A part of ``join`` must be relative
       and cannot hold ``..``.
   * - ``exists()``
     - Whether the path exists. A missing path is ``false``, not an error.
   * - ``stat()``
     - A ``FileInfo`` with ``path``, ``size``, ``isDir`` and ``lastModified``.
   * - ``iterdir()``
     - An async iterable of the direct children, as paths on the same connection.
   * - ``readText()``, ``writeText(text)``, ``readBytes()``, ``writeBytes(data)``
     - The whole content, held in memory.
   * - ``openRead()``, ``openWrite()``
     - Web streams that move the content in chunks of at most 1 MiB. Use them for a large object. A write is
       committed when its stream is closed.
   * - ``mkdir({ existOk })``, ``unlink({ recursive })``
     - Create or delete a directory. An object store has no directories, so ``mkdir`` does nothing there.
   * - ``copy(dst)``, ``move(dst)``
     - Copy or move to another path, which can be on another service or connection. Between two services the content
       streams through the task. S3 has no rename, so a move there is a copy and a delete.

A path that does not exist makes ``stat``, a read, ``unlink``, ``copy`` and ``move`` throw
``StorageNotFoundError``. Any other failure throws ``StorageError``, whose ``code`` is ``AlreadyExists``,
``PermissionDenied``, ``Unsupported``, ``InvalidConfig`` or ``Other``.

.. code-block:: typescript

    let size = 0;
    for await (const chunk of await path.openRead()) size += chunk.length;

Passing a path between tasks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A task that returns a path pushes the XCom a Python ``ObjectStoragePath`` pushes, and a path a Python task returned
arrives in a TypeScript task as an ``ObjectStoragePath``. A path can also be an input of a task in a Dag definition,
and a Python Dag can pass one to a stub task:

.. code-block:: python

    from airflow.sdk import ObjectStoragePath, task


    @task.stub(queue="typescript")
    def summarize(path: ObjectStoragePath): ...


    summarize(ObjectStoragePath("s3://aws_default@airflow-tutorial-data/air_quality.json"))

Pass the path as an argument of its own. A path inside a list or a dict is not accepted from a Python Dag.

Storage services
~~~~~~~~~~~~~~~~

A ``file`` path needs nothing more. The other schemes are served by ``@apache-airflow/ts-sdk-storage``, which is
built on `Apache OpenDAL <https://opendal.apache.org/>`__:

.. list-table::
   :header-rows: 1
   :widths: 20 45 35

   * - Scheme
     - Service
     - Connection type
   * - ``s3``, ``s3a``, ``s3n``
     - Amazon S3 and stores with an S3 API
     - ``aws``
   * - ``gs``, ``gcs``
     - Google Cloud Storage
     - ``google_cloud_platform``
   * - ``abfs``, ``abfss``
     - Azure Data Lake Storage
     - ``adls``, ``wasb``
   * - ``memory``
     - The memory of the task process, gone when the task ends
     - none

Install the package and the native ``opendal`` module next to the bundle on every worker. The Dag processor does not
load them:

.. code-block:: bash

    npm install @apache-airflow/ts-sdk-storage opendal@0.49.13

``airflow-ts-pack`` cannot bundle a native module, so it leaves ``opendal`` out. If the project that builds the bundle
has the storage package installed, ``airflow-ts-pack`` bundles the package, prints the ``opendal`` install command,
and only ``opendal`` has to be next to the bundle. Without the package, the first I/O call on an ``s3://`` path
throws ``NoStorageBackendError``, which names the package.

The storage package reads the connection as the Python provider does:

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - Service
     - Connection fields used
   * - S3
     - ``login`` and ``password``, or ``aws_access_key_id`` and ``aws_secret_access_key`` in the extra, with
       ``aws_session_token``, ``region_name``, ``endpoint_url`` and ``role_arn``. A path with no connection uses
       the credentials OpenDAL finds in the environment.
   * - Google Cloud Storage
     - ``keyfile_dict`` or ``key_path``, ``is_anonymous``, ``scope`` and ``gcs.endpoint`` in the extra.
   * - Azure Data Lake Storage
     - ``tenant_id`` with ``login`` and ``password`` for a service principal, otherwise the account key or
       ``sas_token``.

``storageOptions`` are OpenDAL option names, such as ``endpoint`` or ``region``, and they override the connection.

A connection field the package cannot map fails the call with an ``InvalidConfig`` error that names the field,
so a setting is never dropped silently. Unsupported are the S3 ``profile_name``, SAML and web-identity role
assumption, a custom signer, the Secret Manager keys of Google Cloud, and the ``adl``, ``az``, ``msgraph``,
``sharepoint`` and ``sftp`` schemes. The `package README <https://github.com/apache/airflow/tree/main/ts-sdk/storage>`__
lists every field. To serve another service, pass a ``StorageBackend`` to ``registerStorageBackend`` before the
first call.

Stopping a transfer
~~~~~~~~~~~~~~~~~~~

When Airflow stops the task or its ``executionTimeout`` passes, a read or write inside the task stops at the next
chunk, and a write that was not closed commits nothing. A call that is already running inside OpenDAL cannot be
interrupted. OpenDAL cannot cancel an S3 upload in parts either, so an aborted large write can leave an incomplete
upload behind. Add a bucket lifecycle rule that aborts incomplete uploads.

.. _typescript-sdk/providers:

Providers
---------

A provider supplies operators, and hooks that read Airflow connections. A Dag definition can use the operators of a
Python provider or of a provider written in TypeScript, and a Python Dag can use the TypeScript ones.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Used from
     - Install
   * - A Dag definition, a Python provider
     - ``@apache-airflow/providers-python-<name>`` in the Dag project, and ``apache-airflow-providers-<name>`` in
       the Python worker image, at the version of the binding.
   * - A Dag definition, a TypeScript provider
     - ``@apache-airflow/providers-<name>`` in the Dag project. The Amazon provider also needs ``opendal`` next to
       the bundle.
   * - A Python Dag, a TypeScript provider
     - ``apache-airflow-providers-ts-<name>`` with pip, and ``@apache-airflow/ts-sdk`` with
       ``@apache-airflow/providers-<name>`` in the directory that ``node_modules_path`` names.

Python providers
~~~~~~~~~~~~~~~~

``@apache-airflow/providers-python-amazon`` and ``@apache-airflow/providers-python-common-ai`` hold a binding for
each operator of the Python ``amazon`` and ``common.ai`` providers. A module has the path of the Python module, and an
argument has the Python name in camel case:

.. code-block:: typescript

    import { Dag } from "@apache-airflow/ts-sdk";
    import { S3CreateObjectOperator } from "@apache-airflow/providers-python-amazon/aws/operators/s3";

    const dag = new Dag("store_report", { queue: "typescript" });
    const report = dag.task("build_report", async () => JSON.stringify({ total: 120 }))();
    dag.task(
      "write_report",
      S3CreateObjectOperator({ s3Bucket: "reports", s3Key: "runs/{{ run_id }}.json", data: report }),
    )();

The binding goes into the bundle. A Python worker runs the task, so it needs the Python provider, and the task
takes ``[operators] default_queue`` and not the Dag's ``queue`` (see :ref:`typescript-sdk/operators`). A package has
no binding for an operator that needs an argument JSON cannot hold, such as a callable. Declare that one with
``defineProviderOperator``.

TypeScript providers
~~~~~~~~~~~~~~~~~~~~

``@apache-airflow/providers-amazon`` implements the S3 operators, a sensor and a hook in TypeScript. They keep the
names and arguments of the Python ``amazon`` provider and read the same ``aws`` connection. The task runs on
Node.js, so it needs no Python worker:

.. code-block:: typescript

    import { S3Hook } from "@apache-airflow/providers-amazon/hooks/s3";
    import { S3CreateObjectOperator } from "@apache-airflow/providers-amazon/operators/s3";
    import { S3KeySensor } from "@apache-airflow/providers-amazon/sensors/s3";

    const written = dag.task(
      "write",
      S3CreateObjectOperator({ s3Bucket: "reports", s3Key: "daily/{{ ds }}.json", data: "{}" }),
    )();
    const ready = dag.task(
      "ready",
      S3KeySensor({ bucketKey: "daily/{{ ds }}.json", bucketName: "reports" }),
    )();
    written.before(ready);

    dag.task("count", async () => (await new S3Hook("aws_default").listKeys("reports", "daily/")).length)();

``S3ListOperator`` returns the keys under a prefix, and ``S3ReadObjectOperator`` the text of a key.
``S3CreateObjectOperator`` fails on an existing key unless ``replace`` is true. ``S3KeySensor`` waits in
``reschedule`` mode and reads ``*``, ``?`` and ``[seq]`` as wildcards when ``wildcardMatch`` is true.

The hook reads ``login`` and ``password``, and ``aws_session_token``, ``region_name`` and ``endpoint_url`` from the
extra. A field it cannot apply, such as ``role_arn`` or ``profile_name``, fails the task instead of being ignored. The
package reaches S3 through OpenDAL, so install ``opendal`` next to the bundle as
:ref:`object storage <typescript-sdk/object-storage>` does.

Using a TypeScript provider from a Python Dag
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The classes of ``apache-airflow-providers-ts-amazon`` only describe the operators, with the names and arguments of the
TypeScript ones:

.. code-block:: python

    from airflow.providers.ts.amazon.operators.s3 import S3CreateObjectOperator

    S3CreateObjectOperator(
        task_id="write",
        s3_bucket="reports",
        s3_key="daily/{{ ds }}.json",
        data="{}",
        queue="typescript",
    )

Set the ``queue`` to one that ``[sdk] queue_to_coordinator`` maps to the Node.js coordinator, and give the coordinator a
``node_modules_path`` (see :ref:`typescript-sdk/coordinator-config`). No bundle declares the task, so the coordinator
starts ``airflow-ts-provider-runner`` from that directory. The runner finds the operator by its class path, and
Python renders the templates before the operator runs. A task on a queue that no coordinator takes fails with a
message that names the class.

Writing a provider
~~~~~~~~~~~~~~~~~~

A provider is an npm package with ``@apache-airflow/ts-sdk`` as a peer dependency, and an ``airflow`` field in its
``package.json`` that holds the provider id. Its entry module calls ``registerProvider`` with the operators and hooks it
offers. Each entry loads its module on first use, so the runner loads no library code until a task needs it:

.. code-block:: typescript

    import { registerProvider } from "@apache-airflow/ts-sdk";

    registerProvider({
      provider: "ts.amazon",
      pythonPackage: "apache-airflow-providers-ts-amazon",
      operators: {
        "airflow.providers.ts.amazon.operators.s3.S3ListOperator": async () =>
          (await import("./operators/s3.js")).S3ListOperator,
      },
      hooks: { aws: async () => (await import("./hooks/s3.js")).S3Hook },
    });

An operator is declared as in :ref:`typescript-sdk/operators`, and its ``module`` and ``className`` form the class path
it is registered under. A hook extends ``Hook`` and turns a connection into a client:

.. code-block:: typescript

    import { Hook } from "@apache-airflow/ts-sdk";

    class S3Hook extends Hook<S3Client> {
      static override readonly connTypes = ["aws"];

      constructor(connId = "aws_default") {
        super(connId);
      }

      async getConn(): Promise<S3Client> {
        const conn = await this.getConnection();
        return new S3Client({ accessKeyId: conn.login ?? "", secretAccessKey: conn.password ?? "" });
      }
    }

``getConnection()`` reads the connection once for each hook, and ``connTypes`` lists the ``conn_type`` values it
accepts. Build a hook inside a task. It keeps no state between tasks.

A provider linked into a bundle registers when the bundle imports it. One in ``node_modules_path`` registers when the
runner starts, from every package whose ``package.json`` has an ``airflow`` field. Do not set
``"sideEffects": false`` in the provider's ``package.json``, or a bundler can drop the ``registerProvider`` call.

Run ``airflow-ts-provider-spec`` in the package directory to write ``operator-spec.json``, which lists each operator
with its arguments. Publish the file with the package. The Python wrapper and the bindings for other SDKs are
generated from it. A provider adds no connection type, because connection types and their forms stay in Python.

.. _typescript-sdk/assets:

Assets
------

An asset names data that tasks produce and that Dags schedule on. A Dag definition declares assets, lists them on its
tasks and schedules on them. A task emits and reads asset events in either way of using the SDK. See
:doc:`/authoring-and-scheduling/assets` for the concepts.

Declaring assets
~~~~~~~~~~~~~~~~

.. code-block:: typescript

    import { Asset, AssetAlias, Dag } from "@apache-airflow/ts-sdk";

    const orders = new Asset({ name: "orders", uri: "s3://lake/orders", group: "sales" });
    const customers = Asset.ref({ name: "customers" });
    const dailyExports = new AssetAlias({ name: "daily_exports" });

    const dag = new Dag("orders_etl", { schedule: "@daily", queue: "typescript" });
    dag.task("load", loadOrders, { outlets: [orders] })();
    dag.task("report", buildReport, { inlets: [orders, customers] })();

``new Asset`` takes a ``name`` or a ``uri``, and the one you leave out is the other. ``group``, ``extra``, ``watchers``
and ``accessControl`` are optional. ``accessControl`` names the teams that may produce and consume the asset, and
Airflow reads it only when Multi-Team mode is on. ``Asset.ref({ name })`` and ``Asset.ref({ uri })`` point at an asset
that another Dag defines. ``AssetAlias`` stands for assets that a task names while it runs. ``inlets`` and ``outlets``
take assets, references and aliases, and no conditions.

The SDK sends each URI as you wrote it. Airflow normalizes it when it parses the Dag, so Dags in any language that name
the same data get the same asset. The SDK refuses what needs no Python to refuse, such as an empty name or the reserved
``airflow`` URI scheme.

A task fails before its handler runs when an asset it lists is inactive, for example because another Dag declares the
same name with a different URI, or when an inlet reference points at no asset.

Scheduling on assets
~~~~~~~~~~~~~~~~~~~~

``schedules.asset`` runs a Dag when its asset condition is met. Combine assets with ``and`` and ``or``, or with
``Asset.all`` and ``Asset.any``:

.. code-block:: typescript

    import * as schedules from "@apache-airflow/ts-sdk/schedules";

    new Dag("orders_report", { schedule: schedules.asset(orders) });
    new Dag("orders_and_customers", { schedule: schedules.asset(orders.and(customers)) });
    new Dag("any_feed", { schedule: schedules.asset(Asset.any(orders, Asset.all(customers, dailyExports))) });

``batchAssetEvents`` says whether one run consumes every event that has queued. Left out, it follows
:ref:`[scheduler] batch_asset_events <config:scheduler__batch_asset_events>`. A condition that combines assets with
``and`` always batches, so ``false`` is an error there.

``schedules.assetOrTime(condition, timetable)`` also runs the Dag at the times of a timetable, and
``schedules.assetAndTime(condition, timetable)`` runs it at those times once the condition is met:

.. code-block:: typescript

    new Dag("orders_nightly", {
      schedule: schedules.assetOrTime(orders, schedules.cron("0 3 * * *", "UTC")),
    });

.. _typescript-sdk/assets-emit:

Emitting events
~~~~~~~~~~~~~~~

A task that succeeds emits one event for each asset outlet. ``getContext().outletEvents(asset)`` sets what goes into
those events:

.. code-block:: typescript

    import { getContext } from "@apache-airflow/ts-sdk";

    dag.task(
      "load",
      async () => {
        const ctx = getContext();
        ctx.outletEvents(orders).setExtra({ rows: 42 });
        ctx.outletEvents(orders).addPartitions(["2026-12-01"]);
        await ctx
          .outletEvents(dailyExports)
          .add(new Asset({ name: "orders_2026_12", uri: "s3://lake/orders/2026-12" }), { rows: 7 });
      },
      { outlets: [orders, dailyExports] },
    )();

* ``setExtra(extra)`` sets the ``extra`` of the event, a JSON object, and replaces one set before.
* ``addPartitions(keys)`` emits one event for each partition key in place of the one for the Dag run's partition. A key
  is a string of 1 to 250 characters that is not blank. It throws on an alias.
* ``add(asset, extra?)`` on an alias emits an event for that asset, and Airflow creates the asset when it does not
  exist. Await it before the handler returns. It throws on an outlet that is not an alias.

``outletEvents`` throws for an asset that is not an outlet of the task, and for a reference that points at no asset.
The events go out with the task's success, so a failed task emits none.

.. _typescript-sdk/assets-read:

Reading events
~~~~~~~~~~~~~~

``getContext().triggeringAssetEvents(asset)`` lists the events that caused the Dag run, for an asset, a reference or an
alias. It reads the run context, so it returns at once and gives ``[]`` for an asset with no events.
``getClient().inletEvents(asset)`` reads the events of an inlet, whatever caused the run, with ``query``, ``first`` and
``last``:

.. code-block:: typescript

    import { getClient, getContext } from "@apache-airflow/ts-sdk";

    export async function readOrderEvents() {
      const caused = getContext().triggeringAssetEvents(orders);

      const events = getClient().inletEvents(orders);
      const recent = await events.query({ ascending: false, limit: 5 });
      const oldest = await events.first({ partitionKey: "2026-12-01" });
      const latest = await events.last({ extra: { source: "api" } });
      return { caused: caused.length, recent: recent.length, oldest: oldest?.id, latest: latest?.id };
    }

Every filter is optional, and an event has to match all that are set:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Filter
     - Matches
   * - ``after``, ``before``
     - Events at or after, or at or before, a time. Pass a ``Date`` or an ISO 8601 string with an offset.
   * - ``partitionKey``
     - Events with exactly this partition key.
   * - ``partitionKeyPattern``
     - Events whose partition key matches a regular expression. Airflow refuses it unless
       :ref:`[api] regexp_query_timeout <config:api__regexp_query_timeout>` is a positive number of seconds.
   * - ``extra``
     - Events whose ``extra`` holds each of these keys with exactly this string. A value that is a number or another
       non-string never matches.
   * - ``ascending``, ``limit``
     - Oldest first unless ``ascending`` is ``false``, and at most ``limit`` events. ``query`` only.

``first`` and ``last`` return the oldest and the newest match, or ``null``. ``inletEvents`` throws for an asset that is
not an inlet of the task, before it sends a request.

An event has ``id``, ``timestamp``, ``extra``, ``asset``, ``sourceDagId``, ``sourceTaskId``, ``sourceRunId``,
``sourceMapIndex`` and ``partitionKey``. An event from ``triggeringAssetEvents`` has no ``id`` and adds
``sourceAliases``, the aliases it came through.

.. _typescript-sdk/assets-state:

The asset state store
~~~~~~~~~~~~~~~~~~~~~

The asset state store keeps key/value state for an asset, shared by every task and Dag run that uses it, so one run can
leave a watermark for the next. See :doc:`/core-concepts/asset-state-store` for the concept:

.. code-block:: typescript

    export async function loadNewOrders() {
      const store = getClient().assetStateStore(orders);
      const since = (await store.get<string>("watermark")) ?? "1970-01-01";
      const newest = await loadOrdersSince(since);
      await store.set("watermark", newest);
    }

It has ``get<T>(key)``, ``set(key, value)``, ``delete(key)`` and ``clear()``. A key is a non-empty string, and a value
is JSON and never ``null``, as in the task state store. A value stays until it is deleted. ``get`` returns ``null`` for
a missing key.

``assetStateStore`` takes an asset or a reference that is an inlet or an outlet of the task. It throws for an alias and
for any other asset, before it sends a request. An asset or a reference by name is addressed by name, and a reference
by URI by that URI. Unlike the task state store, it goes through
:ref:`[workers] state_store_backend <config:workers__state_store_backend>` when one is set.

Partitioned assets
~~~~~~~~~~~~~~~~~~

``schedules.partitionedAsset`` runs a Dag for each partition key of its assets, as in :ref:`asset-partitions`. The
builders of ``@apache-airflow/ts-sdk/mappers`` say how the key of an upstream event becomes the key of the Dag run:

.. code-block:: typescript

    import * as mappers from "@apache-airflow/ts-sdk/mappers";

    const hourly = new Asset({ name: "hourly", uri: "s3://lake/hourly" });

    new Dag("daily_report", {
      schedule: schedules.partitionedAsset(hourly, {
        defaultMapper: mappers.startOfDay({ inputFormat: "%Y-%m-%dT%H", outputFormat: "%Y-%m-%d" }),
      }),
    });

A producer adds keys such as ``2026-12-01T10`` with ``addPartitions``, and the run reads its key from
``getContext().dagRun.partitionKey``. An event with a partition key runs only Dags scheduled with ``partitionedAsset``,
and these Dags ignore an event with none. Two events that map to one key, such as two hours of one day, make two runs,
unless a ``rollup`` collects them.

``defaultMapper`` maps the key of an asset with no mapper of its own, and is ``identity()`` when left out. ``mappers``
gives a mapper for each asset as ``[asset, mapper]`` pairs, and an alias takes none.

The builders are:

* ``identity``, ``fixedKey`` and ``allowedKey`` for text keys.
* ``startOfHour``, ``startOfDay``, ``startOfWeek``, ``startOfMonth``, ``startOfQuarter`` and ``startOfYear`` for date
  keys. They take ``inputFormat``, ``outputFormat`` and ``timezone``.
* ``chain`` and ``product`` to combine mappers.
* ``rollup`` and ``fanOut`` for periods. A ``rollup`` runs the Dag once for the upstream keys of a period, as a
  ``window`` lists them, when its ``waitPolicy`` is met. A ``fanOut`` runs it once for each member of the window.
* ``hourWindow``, ``dayWindow``, ``weekWindow``, ``monthWindow``, ``quarterWindow``, ``yearWindow`` and
  ``segmentWindow`` for windows, and ``waitForAll`` and ``minimumCount`` for wait policies.

The SDK refuses the pairings that Airflow refuses, such as a date window around a text mapper, or
``batchAssetEvents: false`` around a rollup, when it builds the Dag.

.. _typescript-sdk/assets-plugins:

References to Python classes
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``@apache-airflow/ts-sdk/python`` names Python classes that a bundle cannot import. Each takes the import path of the
class and the arguments of its constructor, and Airflow builds the class when it parses the Dag:

* ``timetableRef`` is a timetable that a plugin registers, to use as the ``schedule``.
* ``partitionMapperRef`` is a partition mapper that a plugin registers.
* ``triggerRef`` is a ``BaseEventTrigger``, for the ``trigger`` of an ``AssetWatcher``. It takes a triggerer ``queue``
  as an option.

.. code-block:: typescript

    import { Asset, AssetWatcher, Dag, timedelta } from "@apache-airflow/ts-sdk";
    import { timetableRef, triggerRef } from "@apache-airflow/ts-sdk/python";

    new Dag("workdays", {
      schedule: timetableRef("my_plugin.WorkdayTimetable", {
        holidays: "us",
        grace: timedelta({ hours: 1 }),
      }),
    });

    const incoming = new Asset({
      name: "incoming",
      uri: "file:///data/incoming.csv",
      watchers: [
        new AssetWatcher({
          name: "incoming_deleted",
          trigger: triggerRef("airflow.providers.standard.triggers.file.FileDeleteTrigger", {
            filepath: "/data/incoming.csv",
            poke_interval: 2,
          }),
        }),
      ],
    });

An argument is a string, number, boolean, ``null``, ``Date``, ``timedelta()``, asset, array or object. A path under
``airflow.timetables`` or ``airflow.partition_mappers`` is an error, because a builder covers those classes. Install
the plugin where the Dag processor runs. A watcher queues an asset event whenever its trigger fires, so a Dag scheduled
on the asset runs with no task producing it. The triggerer runs the trigger, so install its provider there too.

.. _typescript-sdk/assets-stub:

Assets in a stub task
~~~~~~~~~~~~~~~~~~~~~

A stub TaskHandler has no Dag definition, so the assets of its task are the ``inlets`` and ``outlets`` of the
``@task.stub`` in the Python Dag, mapped or not. A handler names one with an asset or a reference, by name or by URI:

.. code-block:: python

    from airflow.sdk import Asset, dag, task

    orders = Asset(name="orders", uri="s3://lake/orders")


    @dag
    def orders_stub():
        @task.stub(queue="typescript", outlets=[orders])
        def load(): ...

        load()


    orders_stub()

.. code-block:: typescript

    bundle.register(
      new TaskHandler("orders_stub", "load", async () => {
        getContext().outletEvents(Asset.ref({ name: "orders" })).setExtra({ rows: 42 });
      }),
    );

``outletEvents``, ``inletEvents`` and ``assetStateStore`` throw for an asset that the ``@task.stub`` does not declare.
``triggeringAssetEvents`` gives ``[]`` for one. A handler that records no event still emits one for each asset outlet
when it succeeds.

.. _typescript-sdk/retry-policies:

Retry policies
--------------

A retry policy looks at the error a task failed with and decides what happens next. Without one, a failed task runs
again until it has used its ``retries``, after ``retryDelay``. A Dag definition sets ``retryPolicy`` on the Dag, for each
task that sets none of its own, or on a task, which replaces the Dag's policy. The two never merge. See
:ref:`language-sdks/retry-policies` for what a policy can decide and how Airflow applies it in every SDK.

.. code-block:: typescript

    import { Dag, FailTaskError, RetryDecision, RetryPolicy, RetryRule } from "@apache-airflow/ts-sdk";
    import { retryPolicyRef } from "@apache-airflow/ts-sdk/python";

    const dag = new Dag("orders_sync", {
      queue: "typescript",
      retryPolicy: RetryPolicy.chain(
        RetryPolicy.rules(
          RetryRule.on(AuthError, RetryDecision.fail("bad credentials")),
          RetryRule.on([TimeoutError, ConnectionResetError], RetryDecision.retry({ delay: 30 })),
        ),
        retryPolicyRef("airflow.providers.common.ai.policies.retry.LLMRetryPolicy", {
          llm_conn_id: "pydanticai_default",
        }),
      ),
    });

    dag.task(
      "fetch_orders",
      async () => {
        if (!process.env.REGION) throw new FailTaskError("REGION is not set");
        return api.orders();
      },
      {
        retries: 5,
        retryPolicy: async (error, { tryNumber }) => {
          if (!(error instanceof RateLimitError)) return RetryDecision.default();
          return tryNumber > 3
            ? RetryDecision.fail("still rate limited")
            : RetryDecision.retry({ delay: error.retryAfter, reason: "rate limited" });
        },
      },
    )();

    dag.task("audit", auditLedger, { retries: 2, retryPolicy: RetryPolicy.none() })();

A task with no ``retryPolicy`` uses the Dag's chain. It fails an ``AuthError`` at once, retries a timeout after 30
seconds, and asks the Python ``LLMRetryPolicy`` about any other error. ``fetch_orders`` uses its own function instead.
``audit`` opts out of the chain with ``RetryPolicy.none()``, which only a task takes, and uses its ``retries``.

A policy returns a decision. ``RetryDecision`` builds one, with delays and timeouts in seconds. A builder throws for
what Python's decision rejects, such as a negative delay.

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Decision
     - What happens
   * - ``RetryDecision.retry({ delay, reason })``
     - Runs the task again after ``delay``, or after ``retryDelay`` when there is none. A task with no retry left
       fails.
   * - ``RetryDecision.fail(reason)``
     - Fails the task, whatever retries are left.
   * - ``RetryDecision.reschedule({ delay, reason, maxReschedules, rescheduleTimeout })``
     - Runs the task again after ``delay`` without using a retry, as for a sensor in ``reschedule`` mode. It needs
       ``maxReschedules``, ``rescheduleTimeout`` or both, so that it cannot go on forever. Past a bound, the task's
       ``retries`` apply.
   * - ``RetryDecision.default()``
     - Leaves it to ``retries`` and ``retryDelay``.

A ``retryPolicy`` is one of these:

* A function that takes the error and a context. The error is whatever the task threw, typed ``unknown`` since
  JavaScript can throw any value. The context has ``tryNumber``, which is 1 for the first try, ``maxTries`` and ``ti``,
  the failed task instance. The function may be async. If it throws, or returns something that is not a decision, the
  decision is ``default`` and the cause goes to the task log.
* ``RetryPolicy.rules(...)``, built from ``RetryRule`` values. ``RetryRule.on(ErrorClass, decision)`` takes a class or
  an array of classes and matches an error with ``instanceof``. With ``{ matchSubclasses: false }`` it matches only an
  error built by the class itself. ``RetryRule.otherwise(decision)`` matches any thrown value, so put it last. The first
  matching rule decides, and an error that matches none gets ``default``.
* ``RetryPolicy.chain(...)``, which asks its policies in order. The first decision other than ``default`` wins. A chain
  takes functions, rule policies, chains and Python references.
* ``retryPolicyRef(path, kwargs)``, a Python ``RetryPolicy`` named by its import path, with arguments that are plain
  JSON. Python evaluates it, so it must be importable on the worker. See :ref:`language-sdks/retry-policies` for what
  it receives and how :ref:`[sdk] retry_policy_timeout <config:sdk__retry_policy_timeout>` limits it.

``instanceof`` does not match an error from another realm, or one made by a second copy of the same package. A rule
cannot match such an error, so use a function that checks ``error.name``. A Python reference sees the class names of the
error, from its own class up to ``Error``, or ``typeof`` for a thrown value that is not an ``Error``, such as
``string``. Two classes with the same name look the same to it, so tell them apart in an SDK policy.

Throw ``FailTaskError``, or a subclass, to fail the task at once. Airflow does not consult any policy and does not use
the remaining retries.

The reason of a decision becomes the ``retry_reason`` of the try. A rule with no reason of its own gives
``Matched rule for <ErrorType>``, and ``default`` sets none. In a chain, the reason starts with the policy that decided
(``RetryRules``, ``RetryPolicyFunc`` or the class name of a Python reference), and ends with what the earlier policies
said, as in ``LLMRetryPolicy: schema mismatch (after RetryRules: no decision)``. The error message and stack go only to
the task log.

A policy runs when the task's code has returned or been stopped, so a task that failed because ``executionTimeout``
passed gets its policy too.

Two kinds of task take no policy:

* A task of a Python Dag with a stub TaskHandler. ``@task.stub`` rejects its own ``retry_policy``, and the
  ``TaskHandler`` constructor throws when it gets a fourth argument. The task follows its ``retries`` and
  ``retryDelay``. To use a policy, declare the task in a Dag definition (see :ref:`language-sdks/retry-policies`).
* A task that a Python provider operator runs (see :ref:`typescript-sdk/providers`). A ``retryPolicy`` set on the task
  is an error, and the Dag's policy skips it, since the Python worker applies no other setting of the task.

.. _typescript-sdk/callbacks:

Callbacks and deadline alerts
-----------------------------

A Dag definition sets callbacks on the Dag and on its tasks, and deadline alerts on the Dag. See
:ref:`language-sdks/callbacks` for where Airflow runs each of them in every SDK.

.. code-block:: typescript

    import { Dag, getClient, type CallbackContext } from "@apache-airflow/ts-sdk";
    import * as deadlines from "@apache-airflow/ts-sdk/deadlines";
    import { callbackRef } from "@apache-airflow/ts-sdk/python";

    async function notifyTeam(ctx: CallbackContext) {
      const channel = await getClient().getVariable("ops_channel");
      console.log(`${ctx.dagRun?.runId} succeeded, notifying ${channel}`);
    }
    const page = (ctx: CallbackContext) => console.error(`${ctx.dagRun?.dagId} failed: ${ctx.reason}`);
    const pageTask = (ctx: CallbackContext) => console.error(`${ctx.ti?.taskId} failed: ${ctx.error}`);
    function escalate(ctx: CallbackContext) {
      console.error(`${ctx.dagRun?.dagId} missed ${ctx.deadline?.deadlineTime}`);
    }

    const dag = new Dag("daily_report", {
      queue: "typescript",
      onSuccessCallback: [notifyTeam, callbackRef("my_plugin.alerts.notify", { channel: "#ops" })],
      onFailureCallback: page,
      deadline: [
        { name: "sla", reference: deadlines.dagRunQueuedAt(), interval: 3600, callback: escalate },
        {
          reference: deadlines.dagRunLogicalDate(),
          interval: 7200,
          callback: callbackRef("my_plugin.alerts.page", {}, { executor: "CeleryExecutor" }),
        },
      ],
    });

    dag.task(
      "load",
      async () => loadOrders(),
      {
        onExecuteCallback: (ctx) => console.log(`starting try ${ctx.ti?.tryNumber}`),
        onFailureCallback: [
          pageTask,
          callbackRef("airflow.providers.smtp.notifications.smtp.SmtpNotifier", { to: "oncall@example.com" }),
        ],
        onRetryCallback: pageTask,
      },
    )();

The Dag takes ``onSuccessCallback`` and ``onFailureCallback``. A task takes ``onExecuteCallback``,
``onSuccessCallback``, ``onFailureCallback``, ``onRetryCallback`` and ``onSkippedCallback``. Each takes one callback or
an array. A callback is one of two things:

* A function that takes a ``CallbackContext``. It may be async, and it runs in the Node.js runtime, so it can
  use ``getClient()``.
* ``callbackRef(path, kwargs)``, a Python function or class named by its import path, with arguments that are plain
  JSON. Airflow calls a function as ``path(**kwargs, context=context)``, and a class as
  ``path(**kwargs)(context)``, as for a notifier such as ``SmtpNotifier``. ``kwargs`` cannot use the name ``context``.
  It runs in Python on the worker, so the package must be installed there.

An email on failure or retry is a ``callbackRef`` to a notifier. A task has no ``emailOnFailure`` or ``emailOnRetry``.

A ``CallbackContext`` holds what the callback is about, and ``null`` for the rest:

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - Field
     - Value
   * - ``source``
     - ``"task"``, ``"dag"`` or ``"deadline"``.
   * - ``ti``
     - A task callback only: ``taskId``, ``mapIndex``, ``tryNumber``, ``dagId``, ``runId`` and ``dagRun``. ``dagRun``
       is ``null`` when Airflow sends no run context, as for a task that ended in the triggerer.
   * - ``dagRun``
     - A Dag or deadline callback only: the Dag run. A task callback reads its run from ``ti.dagRun``.
   * - ``error``
     - A task failure or retry callback: the message of the error the task ended with.
   * - ``reason``
     - A Dag callback: why the Dag run ended.
   * - ``deadline``
     - A deadline callback: the ``id`` of the missed deadline and its ``deadlineTime``.

Task callbacks
~~~~~~~~~~~~~~

``onExecuteCallback`` runs before the task's code. The callback of the state the task ends in runs after the runtime
has sent that state, for ``skipped`` as well, which a ``SkipError`` causes. Airflow holds a failed or retried task
in ``running`` until its callbacks finish, so a failure callback still sees a running task instance. After a
success, the state is already recorded. The callbacks have ``[core] task_success_overtime`` seconds, and Airflow
stops the runtime when they are not done. A callback that throws or runs out of time is logged and never changes how
the task ended. A deferred, rescheduled, removed or awaiting-input task has not ended, so it runs none.

Functions run in order, and then the Python references of the same callback. Only an ``onExecuteCallback``
reference runs before its functions, since Airflow starts the task's runtime after it.

Dag callbacks and interrupted tasks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A Dag callback runs when the Dag run ends. When the scheduler fails a task whose runtime never reported a state, for
example after a heartbeat timeout, the task's ``onFailureCallback`` or ``onRetryCallback`` runs the same way. The
Dag processor starts the Node.js runtime with the callback request, and the runtime runs the functions in order. A
function that throws is logged, the rest still run, and the callback run then counts as failed. The Python references
run afterwards. In these callbacks the client reads variables, connections and XComs with ``getVariable``,
``getConnection`` and ``getXCom``. Every other call, such as ``setXCom`` or ``taskStateStore``, throws
``CallbackClientError``.

A Dag with a callback function, or an alert with a function, sets ``queue``, or ``callbackQueue`` to send its
callbacks to another queue. ``new Dag`` throws when it sets neither. A worker runs a deadline function on the
coordinator that its queue maps to in ``[sdk] queue_to_coordinator``. ``callbackExecutor`` is the executor a
deadline callback runs on, and defaults to the Dag's ``executor``.

Deadline alerts
~~~~~~~~~~~~~~~

An alert calls its ``callback`` when its ``reference`` plus its ``interval``, in seconds, has passed and the Dag run is
still running. The ``deadlines`` module builds the references Airflow ships:

* ``dagRunLogicalDate()`` and ``dagRunQueuedAt()``.
* ``fixedDatetime(at)``, which takes a ``Date``, or a string with an offset, such as ``"2026-12-31T00:00:00+01:00"``.
* ``averageRuntime({ maxRuns, minRuns })``, the time the alert is created plus the average runtime of the latest
  successful runs. It does not fire until ``minRuns`` runs have succeeded.
* ``deadlineReferenceRef(path, kwargs)`` from the ``python`` module, a class that a plugin registers in
  ``deadline_references``.

An alert's callback is a function, a ``callbackRef`` or an ``asyncCallbackRef``. A function runs in the runtime on a
worker, on the Dag's ``callbackQueue`` or ``queue``, or on the alert's own ``queue``. An alert's ``executor`` needs a
``queue``. A ``callbackRef`` takes an ``executor`` option and runs in Python on a worker.
``asyncCallbackRef(path, kwargs, { queue })`` runs a Python coroutine function in the triggerer.

Airflow finds an alert's function by its name, which ``airflow-ts-pack`` keeps when it minifies. So the function must
be named. An anonymous function, or an arrow function written in the ``callback`` field (which takes the name
``callback``), makes ``new Dag`` throw, and so do two different functions with one name in the Dag. Declare the
function and pass it, as ``escalate`` above does.

Listeners
~~~~~~~~~

The SDK has no listener API. A Python listener that a plugin registers sees a task of a Dag definition as it sees a
Python task: ``on_task_instance_running``, ``on_task_instance_success``, ``on_task_instance_failed`` and
``on_task_instance_skipped`` fire, and so does ``before_stopping``. The workers need the listener plugins.
:ref:`[sdk] sidecar_hook_timeout <config:sdk__sidecar_hook_timeout>` limits each hook, and a hook that raises or runs
too long never fails the task. A task of a Python Dag with a stub TaskHandler fires none of them.

Logging
-------

Anything a task writes to stdout or stderr, such as ``console.log`` or ``console.error``, appears in the
Airflow task log: stdout at ``INFO`` level, stderr at ``ERROR``. There is no dedicated structured-logging API
yet.

.. _typescript-sdk/durations:

Durations
---------

Every duration in the SDK is a number of seconds, with no unit in its name: the Dag and task options
``retryDelay``, ``executionTimeout`` and ``dagrunTimeout``, ``responseTimeout`` on a human-in-the-loop task,
``pokeInterval`` on ``triggerDagRun``, and ``retention`` in the task state store.

.. _typescript-sdk/types:

XCom type mapping
-----------------

XComs are stored as JSON, so a value read with ``getXCom`` arrives as the matching JavaScript type:

.. list-table::
   :header-rows: 1
   :widths: 25 35 40

   * - Python type
     - JSON
     - JavaScript type
   * - ``int``
     - number (integer)
     - ``number`` (see note)
   * - ``float``
     - number (decimal)
     - ``number``
   * - ``str``
     - string
     - ``string``
   * - ``bool``
     - boolean
     - ``boolean``
   * - ``None``
     - null
     - ``null``
   * - ``list``
     - array
     - ``Array``
   * - ``dict``
     - object
     - ``object``
   * - ``ObjectStoragePath``
     - object with a ``__classname__`` of ``airflow.sdk.io.path.ObjectStoragePath``
     - ``ObjectStoragePath``, see :ref:`typescript-sdk/object-storage`

.. note::

  JavaScript has a single ``number`` type, so integers and decimals arrive as the same type, and an integer
  larger than ``Number.MAX_SAFE_INTEGER`` (2\ :sup:`53` − 1) may lose precision.

Human-in-the-loop tasks
-----------------------

``approval`` and ``hitl``, from ``@apache-airflow/ts-sdk/hitl``, make a task that waits for a person, as Python's
``ApprovalOperator`` and ``HITLOperator`` do. Pass one to ``dag.task`` in place of a handler. Options are the
Python keyword arguments in camelCase:

.. code-block:: typescript

    import { approval } from "@apache-airflow/ts-sdk/hitl";

    const signOff = dag.task(
      "sign_off",
      approval({
        subject: ({ report }: { report: { version: string } }) => `Ship ${report.version}?`,
        responseTimeout: 4 * 60 * 60, // seconds
        defaults: "Reject",
        params: { replicas: { value: 3, schema: { type: "integer", minimum: 1 } } },
      }),
    )({ report });

    signOff.before(published);

The task waits in ``awaiting_input`` without holding a worker slot, and resumes once someone responds on the
**Required Actions** page or ``responseTimeout`` passes.

* ``subject`` and ``body`` (Markdown) are a string, or a function of the task's inputs.
* ``responseTimeout`` is in seconds. When it passes, ``defaults`` is applied, or the task fails without one.
  ``executionTimeout`` is rejected on a HITL task.
* ``params`` adds form fields, each with a ``value`` that pre-fills it, and an optional ``description`` and
  JSON Schema. Answers arrive as ``paramsInput``. An answer that fills in some params but not exactly the declared ones
  fails the task, as ``HITLOperator`` does. The values are not yet checked against their schema when the task resumes,
  so an answer given through the REST API can fall outside it.
* ``assignedUsers`` limits who can respond.
* The task returns ``{ chosenOptions, paramsInput, respondedAt, respondedByUser, timedout }``.

On ``"Reject"``, ``approval`` succeeds and skips the tasks directly downstream, as ``ApprovalOperator`` does.
Set ``failOnReject: true`` to fail instead, or ``ignoreDownstreamTriggerRules: true`` to skip everything
downstream. ``hitl`` takes any ``options``, with ``multiple`` for several, and never skips or fails on the answer.

A retry or a cleared task writes a fresh request. Branching on the response and notifiers are not supported yet.
``ts-sdk/example/src/hitl.ts`` has one Dag per human-in-the-loop feature.

.. _typescript-sdk/build:

Building a bundle
-----------------

``airflow-ts-pack``, shipped with the SDK, builds your entry module and everything it imports into a single
file, ``bundle.min.mjs``. That file is all you deploy: it needs no ``node_modules`` and no separate metadata
file, and Airflow refuses to run a bundle whose content was changed after it was built.

The exception is :ref:`object storage <typescript-sdk/object-storage>` on a store other than ``file``, which needs
the native ``opendal`` module in a ``node_modules`` next to the bundle.

.. code-block:: bash

    npx airflow-ts-pack src/main.ts --outdir dist

* ``--outdir <dir>`` sets the output directory (default ``dist``).
* ``--outfile <path>`` names the output file exactly, which helps when one directory holds several bundles.
  The name must end in ``.min.mjs``.

``--outdir`` and ``--outfile`` cannot be used together. ``esbuild`` must be installed before you build; the
runtime install of ``@apache-airflow/ts-sdk`` does not need it.

The bundle's code is minified, with license banners of bundled dependencies kept. The Airflow UI's **Code**
view shows the file each Dag is declared in, as you wrote it.

Deploying
---------

Where the bundle goes depends on what it contains.

Dag definition
~~~~~~~~~~~~~~

Put the bundle in a Dag bundle, such as the default ``dags-folder`` bundle. The Dag processor runs each
``*.min.mjs`` bundle it finds with ``node`` to read its Dags, as it reads any other Dag file, so the Dag processor
needs Node.js and the same ``[sdk]`` configuration as the workers:

.. code-block:: ini

    [sdk]
    coordinators = {"ts": {"classpath": "airflow.sdk.coordinators.node.NodeCoordinator"}}
    queue_to_coordinator = {"typescript": "ts"}

With more than one ``NodeCoordinator``, map each Dag bundle that holds ``*.min.mjs`` bundles to one of them in
``[sdk] dag_bundle_to_coordinator``, such as ``{"dags-folder": "ts"}``, or its bundles fail to parse.

Their tasks run from the same Dag bundle, at the version their Dag run was created with, so a Dag declared in
TypeScript needs no coordinator option to find its bundle.

A bundle that fails its integrity check, or whose Dags cannot be read or have a cycle, shows up as an import
error, and the other Dags keep working. Do not declare the same ``dag_id`` in a Python file of that Dag bundle
too: the two overwrite each other on every parse.

Python Dag with stub TaskHandler
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

By default, the coordinator loads the bundle that implements a stub task from the stub task's own Dag bundle,
at the version its Dag run was created with, so the bundle goes next to the Python Dag that declares the stub.

To keep such bundles in a Dag bundle of their own, name it with ``task_handler_bundle_name``. A task then uses
the version that bundle is on when the task starts:

.. code-block:: ini

    [sdk]
    coordinators = {
      "ts": {
        "classpath": "airflow.sdk.coordinators.node.NodeCoordinator",
        "kwargs": {"task_handler_bundle_name": "ts-handlers"}
      }
    }
    queue_to_coordinator = {"typescript": "ts"}

File names do not matter beyond the ``.min.mjs`` suffix, so one Dag bundle can hold several bundles.

The Dag processor also reads a bundle that only implements stub tasks, which starts ``node`` once per parse
and finds no Dags. List such bundles in ``.airflowignore`` to skip that; the coordinator still finds them.

Where the configuration is needed
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The coordinator runs where tasks run, so the ``[sdk]`` configuration and Node.js are needed on the workers.
With ``CeleryExecutor``, set them on the Celery workers. With ``LocalExecutor``, tasks run in the scheduler's
process, so set them there. The Dag processor needs them to read Dags declared in TypeScript, and to run the
callbacks of a Dag and of an interrupted task. If it has the ``[sdk]`` configuration, it needs Node.js even without
such Dags, since it runs every ``*.min.mjs`` bundle it finds. The API server never needs them.

There is no separate Node.js service to run: the worker starts the bundle with ``node`` once per task
instance.

.. _typescript-sdk/coordinator-config:

:class:`~airflow.sdk.coordinators.node.NodeCoordinator` configuration
---------------------------------------------------------------------

The ``kwargs`` of a ``coordinators`` entry are passed to
:class:`~airflow.sdk.coordinators.node.NodeCoordinator`, and all of them are optional:

.. list-table::
   :header-rows: 1
   :widths: 30 15 55

   * - Parameter
     - Default
     - Description
   * - ``task_handler_bundle_name``
     - *(unset)*
     - The Dag bundle to load the bundles that implement stub tasks from. When unset, a stub task loads its
       bundle from its own Dag bundle. It must be registered in ``[dag_processor] dag_bundle_config_list``.
   * - ``node_executable``
     - ``"node"``
     - Path to the ``node`` binary.
   * - ``node_modules_path``
     - *(unset)*
     - A ``node_modules`` directory with ``@apache-airflow/ts-sdk`` and the TypeScript providers installed.
       When set, a task of a Python Dag that no bundle declares runs in the provider runner of that SDK,
       which loads the provider operator the task names. A bundle must then declare the task, not only its
       Dag, to run it. A bundle that cannot be read or fails its integrity check fails the task.
   * - ``task_startup_timeout``
     - ``10.0``
     - Seconds to wait for a task's bundle to start. Increase it if your bundle starts slowly, for example on
       constrained hardware.

``task_handler_bundle_name`` only concerns stub tasks: a Dag declared in TypeScript always runs from
the Dag bundle it was read from.

``queue_to_coordinator`` maps a queue to a coordinator entry, so every task on that queue runs on Node.js.

.. _typescript-sdk/limitations:

Limitations
-----------

* **A Dag declared in TypeScript cannot express everything yet.** Mapped task groups have no TypeScript form.
  Declare such a Dag in Python, and implement its tasks in TypeScript with
  :func:`@task.stub <airflow.sdk.task.stub>`.
* **Cluster policies do not apply to Dags declared in TypeScript.** ``dag_policy`` and ``task_policy`` do not
  run when the Dag processor reads them.
* **Some CLI commands do not take a Dag declared in TypeScript.** ``airflow dags test``, ``tasks test`` and
  ``tasks render`` refuse it, and ``airflow dags reserialize`` skips it.
* **Only a loop's ``all()`` reads every iteration of a loop task from outside the loop.** The ``TaskHandler``
  of a Python Dag's stub task and ``getClient().getXCom()`` read one value, and Airflow refuses a one-value
  read of a loop task from outside its loop. Read the loop's output in a Python task, or declare the Dag in
  TypeScript and pass the loop's ``all()`` as an input.
* **A stub task of a Python Dag has no task callbacks.** :func:`@task.stub <airflow.sdk.task.stub>` raises an error for
  a callback or ``email`` set on the task, so a Python Dag keeps only its Dag callbacks, and a stub task fires no
  listener hook.
* **Some callback features are missing.** A deadline callback written as a function runs on a worker, and only a
  Python coroutine function runs in the triggerer, through ``asyncCallbackRef``. An alert's ``interval`` is a number
  of seconds, so there is no ``VariableInterval``. There is no listener API, so a listener is a Python plugin. A
  task has no ``emailOnFailure`` or ``emailOnRetry``, so use a ``callbackRef`` to a notifier.
* **Experimental.** The API may change in incompatible ways between releases.
* **One Node.js process per task instance.** Tasks cannot share in-process state; use XComs or an external
  store.
