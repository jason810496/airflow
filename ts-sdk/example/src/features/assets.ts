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

// Schedules, assets and timetables of Dag definitions, and the assets of a Python Dag with stub TaskHandler.
//
// Schedules: `ts_sched_*` send a schedule string as written, and each `ts_timetable_*` Dag uses one builder of
// `schedules`. `ts_workday` schedules on the `WorkdayTimetable` that the plugin `ts_example_timetables`
// registers.
//
// Assets: `ts_assets_producer` declares assets, an alias and references as task inlets and outlets and emits
// events. The `ts_assets_*` consumers schedule on `ts_orders` and on conditions of it, and read the events that
// triggered them. `ts_incoming` has a watcher on a `FileDeleteTrigger`, and `ts_watch_consumer` runs when it
// fires. `ts_assets_alias_inlet`, `ts_assets_filters` and `ts_assets_state` read events and the asset state
// store.
//
// Partitions: the `ts_partition_*` Dags schedule on `schedules.partitionedAsset()`, each with a mapper from
// `mappers`, including `FiscalQuarterMapper` of the plugin `ts_example_partition_mappers`.
//
// Failures: `ts_assets_undeclared`, `ts_assets_inlet_undeclared` and `ts_assets_state_undeclared` use an asset
// the task does not declare, `ts_assets_missing_ref` has an inlet reference that points at no asset, and the two
// `ts_assets_dup_*` Dags declare one asset name with different URIs, so only one of them is active.
//
// Stub tasks: the assets of a stub TaskHandler come from the `@task.stub` of its Python Dag. `ts_assets_stub`
// and `ts_assets_stub_flow` emit and read events, and `ts_assets_stub_triggered` runs when `ts_stub_orders` is
// updated.

import {
  Asset,
  AssetAlias,
  AssetWatcher,
  Bundle,
  Dag,
  getClient,
  getContext,
  TaskHandler,
  timedelta,
  type Timetable,
} from "@apache-airflow/ts-sdk";
import * as mappers from "@apache-airflow/ts-sdk/mappers";
import { partitionMapperRef, timetableRef, triggerRef } from "@apache-airflow/ts-sdk/python";
import * as schedules from "@apache-airflow/ts-sdk/schedules";

const TAGS = ["typescript", "assets"];
const START_DATE = new Date("2026-01-01T00:00:00Z");

/** A Dag with one task that returns its id, so a run shows that its schedule parsed. */
function scheduledDag(
  dagId: string,
  schedule: string | Timetable | undefined,
  options: { maxActiveRuns?: number } = {},
): Dag {
  const dag = new Dag(dagId, {
    schedule,
    startDate: START_DATE,
    catchup: false,
    tags: TAGS,
    queue: "typescript",
    ...options,
  });
  dag.task("noop", async () => `ran ${dagId}`)();
  return dag;
}

/** A Dag that Airflow runs only when it is triggered. */
function manualDag(dagId: string): Dag {
  return new Dag(dagId, { tags: TAGS, queue: "typescript" });
}

const presetDags = [
  scheduledDag("ts_sched_daily", "@daily"),
  scheduledDag("ts_sched_quarterly", "@quarterly"),
  scheduledDag("ts_sched_cron", "30 3 * * MON-FRI"),
  scheduledDag("ts_sched_once", "@once"),
  scheduledDag("ts_sched_continuous", "@continuous", { maxActiveRuns: 1 }),
  scheduledDag("ts_sched_none", undefined),
];

const orders = new Asset({
  name: "ts_orders",
  uri: "file:///tmp/airflow-assets/orders",
  group: "sales",
  extra: { owner: "ts" },
});
// Airflow normalizes this to file:///tmp/airflow-assets/Customers.
const customers = new Asset({ name: "ts_customers", uri: "FILE:///tmp/airflow-assets/Customers/" });
const nameOnly = new Asset({ name: "ts_name_only" });
const uriOnly = new Asset({ uri: "file:///tmp/airflow-assets/uri-only" });
const exportsAlias = new AssetAlias({ name: "ts_daily_exports", group: "sales" });
const guarded = new Asset({
  name: "ts_guarded",
  uri: "file:///tmp/airflow-assets/guarded",
  accessControl: { producerTeams: ["sales"], consumerTeams: ["finance"], allowGlobal: false },
});

const producer = manualDag("ts_assets_producer");
const produce = producer.task(
  "produce",
  async () => {
    const ctx = getContext();
    ctx.outletEvents(orders).setExtra({ rows: 42, mode: "full" });
    ctx.outletEvents(orders).addPartitions(["2026-12-01"]);
    return "produced";
  },
  { outlets: [orders, customers] },
)();
// An event with a partition key only reaches Dags scheduled on a partitioned asset, so this event, which has
// none, is the one that runs the consumers below. It runs after `produce`, so the consumers see both events.
const refresh = producer.task(
  "refresh",
  async () => {
    getContext().outletEvents(orders).setExtra({ rows: 1, mode: "incremental" });
    return "refreshed";
  },
  { outlets: [orders] },
)();
producer.task(
  "export",
  async () => {
    const exported = new Asset({
      name: "ts_export_1",
      uri: "FILE:///tmp/airflow-assets/Exports/1/",
      extra: { kind: "csv" },
    });
    await getContext().outletEvents(exportsAlias).add(exported, { rows: 7 });
    return "exported";
  },
  { outlets: [exportsAlias] },
)();
producer.task("note", async () => "noted", { outlets: [nameOnly, uriOnly, guarded] })();
const plan = producer.task(
  "plan",
  async () => {
    const client = getClient();
    const byName = await client.inletEvents(Asset.ref({ name: "ts_orders" })).query();
    const byUri = await client
      .inletEvents(Asset.ref({ uri: "file:///tmp/airflow-assets/orders" }))
      .query();
    return { byName: byName.map((event) => event.id), byUri: byUri.map((event) => event.id) };
  },
  {
    inlets: [
      Asset.ref({ name: "ts_orders" }),
      Asset.ref({ uri: "file:///tmp/airflow-assets/orders" }),
    ],
  },
)();
produce.before(refresh);
refresh.before(plan);

const undeclaredOutlet = manualDag("ts_assets_undeclared");
undeclaredOutlet.task(
  "emit",
  async () => {
    getContext().outletEvents(guarded).setExtra({ rows: 1 });
    return "never";
  },
  { outlets: [orders] },
)();

const undeclaredInlet = manualDag("ts_assets_inlet_undeclared");
undeclaredInlet.task(
  "read",
  async () => {
    getClient().inletEvents(guarded);
    return "never";
  },
  { inlets: [orders] },
)();

const aliasReader = manualDag("ts_assets_alias_inlet");
aliasReader.task(
  "read",
  async () => {
    const events = await getClient().inletEvents(exportsAlias).query();
    return events.map((event) => ({
      asset: event.asset.name,
      extra: event.extra,
      sourceTaskId: event.sourceTaskId,
    }));
  },
  { inlets: [exportsAlias] },
)();

// Runs after the producer and `emit_stub` have emitted events for `ts_orders`.
const eventFilters = manualDag("ts_assets_filters");
eventFilters.task(
  "read",
  async () => {
    const events = getClient().inletEvents(orders);
    const all = await events.query();
    const middle = all[Math.floor(all.length / 2)]!.timestamp;
    const refused = async (params: Parameters<typeof events.query>[0]) => {
      try {
        await events.query(params);
        return null;
      } catch (error) {
        return (error as Error).message;
      }
    };
    return {
      all: all.length,
      ascending: all.every((event, i) => i === 0 || event.timestamp >= all[i - 1]!.timestamp),
      partitioned: (await events.query({ partitionKey: "2026-12-01" })).length,
      pattern: (await events.query({ partitionKeyPattern: "^2026-12-" })).length,
      patternMiss: (await events.query({ partitionKeyPattern: "^2027-" })).length,
      numberExtra: (await events.query({ extra: { rows: "42" } })).length,
      stringExtra: (await events.query({ extra: { mode: "full" } })).length,
      viaStub: (await events.query({ extra: { via: "stub" } })).length,
      after: (await events.query({ after: middle })).length,
      afterWithOffset: (await events.query({ after: middle.toISOString().replace("Z", "+00:00") }))
        .length,
      beforeMiddle: (await events.query({ before: middle })).length,
      afterFuture: (await events.query({ after: new Date(Date.now() + 86_400_000) })).length,
      limited: (await events.query({ limit: 2 })).length,
      source: all[0]!.sourceDagId,
      naiveTime: await refused({ after: "2026-12-01T00:00:00" }),
    };
  },
  { inlets: [orders] },
)();

const missingAssetRef = manualDag("ts_assets_missing_ref");
missingAssetRef.task("plan", async () => "never", {
  inlets: [Asset.ref({ name: "ts_does_not_exist" })],
})();

// Airflow keeps one asset for a name, so one of the two never becomes active.
const duplicateDags = ["a", "b"].map((suffix) => {
  const dag = manualDag(`ts_assets_dup_${suffix}`);
  dag.task("emit", async () => `ran ${suffix}`, {
    outlets: [new Asset({ name: "ts_dup", uri: `file:///tmp/airflow-assets/dup-${suffix}` })],
  })();
  return dag;
});

/** A Dag scheduled on assets, with one task that reads `ts_orders` as an inlet. */
function assetConsumer(
  dagId: string,
  schedule: Timetable,
  consume: () => Promise<unknown> = async () => `ran ${dagId}`,
): Dag {
  const dag = new Dag(dagId, {
    schedule,
    startDate: START_DATE,
    catchup: false,
    tags: TAGS,
    queue: "typescript",
  });
  dag.task("consume", consume, { inlets: [orders] })();
  return dag;
}

const consumerDags = [
  assetConsumer("ts_assets_consumer", schedules.asset(orders), async () => {
    const why = getContext().triggeringAssetEvents(orders);
    const client = getClient();
    const recent = await client.inletEvents(orders).query({ ascending: false, limit: 5 });
    const first = await client.inletEvents(orders).first({ partitionKey: "2026-12-01" });
    const lastFull = await client.inletEvents(orders).last({ extra: { mode: "full" } });
    const newest = await client.inletEvents(orders).last();
    return {
      triggering: why.map((event) => ({ extra: event.extra, task: event.sourceTaskId })),
      recent: recent.map((event) => event.id),
      firstPartitioned: first?.partitionKey ?? null,
      lastFull: lastFull?.id ?? null,
      newest: newest?.id ?? null,
    };
  }),
  assetConsumer("ts_assets_batched", schedules.asset(orders, { batchAssetEvents: true })),
  // `customers` is in the schedule but not an inlet, and the author writes its URI before normalization.
  assetConsumer("ts_assets_all", schedules.asset(orders.and(customers)), async () => {
    const ctx = getContext();
    return {
      orders: ctx.triggeringAssetEvents(orders).length,
      customers: ctx.triggeringAssetEvents(customers).length,
      byUri: ctx.triggeringAssetEvents(Asset.ref({ uri: "file:///tmp/airflow-assets/Customers" }))
        .length,
      other: ctx.triggeringAssetEvents(nameOnly).length,
    };
  }),
  assetConsumer(
    "ts_assets_any",
    schedules.asset(Asset.any(orders, Asset.all(customers, exportsAlias))),
  ),
  assetConsumer("ts_assets_ref", schedules.asset(Asset.ref({ name: "ts_orders" })), async () => {
    const events = getContext().triggeringAssetEvents(Asset.ref({ name: "ts_orders" }));
    return { byRef: events.length, sources: events.map((event) => event.sourceTaskId) };
  }),
  assetConsumer("ts_assets_guarded", schedules.asset(guarded)),
];

const mappedOutlets = manualDag("ts_assets_mapped");
mappedOutlets
  .task("fan", async ({ n }: { n: number }) => n * 2, { outlets: [orders] })
  .expand({ n: [1, 2, 3] });

const workdayDag = scheduledDag(
  "ts_workday",
  timetableRef("ts_example_timetables.WorkdayTimetable", {
    holidays: "us",
    grace: timedelta({ hours: 1 }),
    not_before: new Date("2026-01-01T00:00:00Z"),
    labels: { team: "ts", tier: "demo" },
  }),
);

const incomingPath = "/tmp/airflow-assets/incoming.csv";
const incoming = new Asset({
  name: "ts_incoming",
  uri: `file://${incomingPath}`,
  watchers: [
    new AssetWatcher({
      name: "incoming_file",
      trigger: triggerRef("airflow.providers.standard.triggers.file.FileDeleteTrigger", {
        filepath: incomingPath,
        poke_interval: 2,
      }),
    }),
  ],
});
const watchConsumer = new Dag("ts_watch_consumer", {
  schedule: schedules.asset(incoming),
  startDate: START_DATE,
  catchup: false,
  tags: TAGS,
  queue: "typescript",
});
watchConsumer.task("consume", async () => "ran ts_watch_consumer", { inlets: [incoming] })();

const nightly = schedules.cron("0 3 * * *", "UTC");
const timetableDags = [
  scheduledDag(
    "ts_timetable_cron_tz",
    schedules.cron("0 3 * * *", "Europe/Amsterdam", { interval: 3600 }),
  ),
  scheduledDag("ts_timetable_cron_di", schedules.cronDataInterval("0 3 * * *", "Europe/Amsterdam")),
  scheduledDag(
    "ts_timetable_multi_cron",
    schedules.multipleCron(["0 3 * * 1-5", "0 9 * * 6"], "UTC", { interval: 600 }),
  ),
  scheduledDag(
    "ts_timetable_cron_partition",
    schedules.cronPartition("0 * * * *", "UTC", { keyFormat: "%Y-%m-%dT%H" }),
  ),
  scheduledDag("ts_timetable_delta", schedules.delta(6 * 3600, { interval: 3600 })),
  scheduledDag("ts_timetable_delta_di", schedules.deltaDataInterval(86400)),
  scheduledDag("ts_timetable_delta_minute", schedules.delta(60)),
  scheduledDag(
    "ts_timetable_events",
    schedules.events(["2099-03-02T00:00:00Z", new Date("2099-03-01T12:00:00Z")], {
      description: "Two dates",
    }),
  ),
  scheduledDag("ts_timetable_once", schedules.once()),
  scheduledDag("ts_timetable_continuous", schedules.continuous(), { maxActiveRuns: 1 }),
  scheduledDag("ts_timetable_none", schedules.none()),
  scheduledDag("ts_timetable_partitioned_at_runtime", schedules.partitionedAtRuntime()),
  scheduledDag("ts_timetable_asset_or_time", schedules.assetOrTime(orders, nightly)),
  scheduledDag(
    "ts_timetable_asset_and_time",
    schedules.assetAndTime(orders.and(customers), nightly),
  ),
];

const hourly = new Asset({ name: "ts_hourly", uri: "file:///tmp/airflow-assets/hourly" });
const raw = new Asset({ name: "ts_raw", uri: "file:///tmp/airflow-assets/raw" });
const weekly = new Asset({ name: "ts_weekly", uri: "file:///tmp/airflow-assets/weekly" });
const daily = new Asset({ name: "ts_daily", uri: "file:///tmp/airflow-assets/daily" });
const regional = new Asset({ name: "ts_regional", uri: "file:///tmp/airflow-assets/regional" });
const hourToDay = () =>
  mappers.startOfDay({ inputFormat: "%Y-%m-%dT%H", outputFormat: "%Y-%m-%d" });
const partitionDags = [
  scheduledDag("ts_partition_identity", schedules.partitionedAsset(hourly)),
  scheduledDag(
    "ts_partition_consumer",
    schedules.partitionedAsset(hourly, { defaultMapper: hourToDay() }),
  ),
  scheduledDag(
    "ts_partition_pairs",
    schedules.partitionedAsset(hourly.and(raw), {
      defaultMapper: mappers.identity(),
      mappers: [
        [hourly, hourToDay()],
        [raw, mappers.identity()],
      ],
    }),
  ),
  scheduledDag(
    "ts_partition_product",
    schedules.partitionedAsset(regional, {
      defaultMapper: mappers.product([hourToDay(), mappers.allowedKey(["eu", "us"])], {
        delimiter: "|",
      }),
    }),
  ),
  scheduledDag(
    "ts_partition_rollup",
    schedules.partitionedAsset(hourly, {
      defaultMapper: mappers.rollup({
        upstream: mappers.startOfDay({ inputFormat: "%Y-%m-%dT%H" }),
        window: mappers.dayWindow(),
        waitPolicy: mappers.minimumCount(2),
      }),
    }),
  ),
  scheduledDag(
    "ts_partition_rollup_all",
    schedules.partitionedAsset(hourly, {
      defaultMapper: mappers.rollup({
        upstream: mappers.startOfDay({ inputFormat: "%Y-%m-%dT%H" }),
        window: mappers.dayWindow(),
      }),
    }),
  ),
  scheduledDag(
    "ts_partition_fanout",
    schedules.partitionedAsset(weekly, {
      defaultMapper: mappers.fanOut({
        upstream: mappers.startOfWeek({ inputFormat: "%Y-%m-%d" }),
        window: mappers.weekWindow(),
        maxDownstreamKeys: 7,
      }),
    }),
  ),
  scheduledDag(
    "ts_partition_plugin",
    schedules.partitionedAsset(daily, {
      defaultMapper: partitionMapperRef("ts_example_partition_mappers.FiscalQuarterMapper", {
        start_month: 4,
      }),
    }),
  ),
];

const assetState = manualDag("ts_assets_state");
const cycle = assetState.task(
  "cycle",
  async () => {
    const store = getClient().assetStateStore(orders);
    await store.set("watermark", "w1");
    const got = await store.get<string>("watermark");
    await store.delete("watermark");
    const gone = await store.get("watermark");
    await store.set("a", { x: 1 });
    await store.clear();
    return { got, gone, cleared: await store.get("a") };
  },
  { inlets: [orders] },
)();
const writer = assetState.task(
  "writer",
  async () => {
    await getClient()
      .assetStateStore(orders)
      .set("shared", { rows: 42, tags: ["a", "b"] });
    return "written";
  },
  { inlets: [orders] },
)();
// The reference by URI addresses the asset the writer stored a value for by name.
const reader = assetState.task(
  "reader",
  async () => {
    const store = getClient().assetStateStore(
      Asset.ref({ uri: "file:///tmp/airflow-assets/orders" }),
    );
    return { shared: await store.get("shared"), missing: await store.get("missing") };
  },
  { inlets: [Asset.ref({ uri: "file:///tmp/airflow-assets/orders" })] },
)();
cycle.before(writer);
writer.before(reader);

const undeclaredState = manualDag("ts_assets_state_undeclared");
undeclaredState.task(
  "undeclared",
  async () => {
    getClient().assetStateStore(guarded);
    return "never";
  },
  { outlets: [orders] },
)();
undeclaredState.task(
  "alias",
  async () => {
    getClient().assetStateStore(exportsAlias as unknown as Asset);
    return "never";
  },
  { inlets: [exportsAlias] },
)();

const dags = [
  ...presetDags,
  producer,
  undeclaredOutlet,
  undeclaredInlet,
  aliasReader,
  eventFilters,
  missingAssetRef,
  ...duplicateDags,
  ...consumerDags,
  mappedOutlets,
  workdayDag,
  watchConsumer,
  ...timetableDags,
  ...partitionDags,
  assetState,
  undeclaredState,
];

const STUB_ORDERS_URI = "file:///tmp/airflow-assets/stub_orders";
const stubOrdersRef = Asset.ref({ name: "ts_stub_orders" });

const stubEmit = new TaskHandler("ts_assets_stub", "emit_stub", async () => {
  const ctx = getContext();
  const seen = await getClient()
    .inletEvents(Asset.ref({ name: "ts_orders" }))
    .query({ limit: 3 });
  ctx.outletEvents(orders).setExtra({ rows: 5, via: "stub", seen: seen.length });
  await ctx
    .outletEvents(exportsAlias)
    .add(new Asset({ name: "ts_export_stub", uri: "file:///tmp/airflow-assets/exports/stub" }));
  return "stubbed";
});

const stubProduce = new TaskHandler("ts_assets_stub_flow", "produce_stub", async () => {
  getContext().outletEvents(stubOrdersRef).setExtra({ via: "stub" });
  return "produced";
});

const stubConsume = new TaskHandler("ts_assets_stub_flow", "consume_stub", async () => {
  const events = await getClient().inletEvents(stubOrdersRef).query();
  const store = getClient().assetStateStore(Asset.ref({ name: "ts_stub_orders" }));
  await store.set("seen", events.length);
  const stored = await store.get<number>("seen");
  await store.delete("seen");
  return {
    events: events.map((event) => ({ extra: event.extra, sourceTaskId: event.sourceTaskId })),
    stored,
    byUri: (
      await getClient()
        .inletEvents(Asset.ref({ uri: STUB_ORDERS_URI }))
        .query()
    ).length,
  };
});

// Calls no asset accessor: the outlet of its Python task still emits one default event.
const stubQuiet = new TaskHandler("ts_assets_stub_flow", "quiet_stub", async () => "quiet");

const stubRefOut = new TaskHandler("ts_assets_stub_flow", "ref_out_stub", async () => {
  getContext()
    .outletEvents(
      new Asset({ name: "ts_stub_quiet", uri: "file:///tmp/airflow-assets/stub_quiet" }),
    )
    .setExtra({ via: "ref" });
  return "ref";
});

const stubEach = new TaskHandler(
  "ts_assets_stub_flow",
  "each_stub",
  async ({ n }: { n: number }) => {
    getContext()
      .outletEvents(
        new Asset({ name: "ts_stub_each", uri: "file:///tmp/airflow-assets/stub_each" }),
      )
      .setExtra({ n });
    return n;
  },
);

// Its Python task declares no asset, so every accessor throws.
const stubBare = new TaskHandler("ts_assets_stub_flow", "bare_stub", async () => {
  const refused = (call: () => unknown) => {
    try {
      call();
      return null;
    } catch (error) {
      return (error as Error).message;
    }
  };
  return {
    outlet: refused(() => getContext().outletEvents(stubOrdersRef)),
    inlet: refused(() => getClient().inletEvents(stubOrdersRef)),
    triggering: getContext().triggeringAssetEvents(stubOrdersRef).length,
  };
});

const stubReact = new TaskHandler("ts_assets_stub_triggered", "react_stub", async () => {
  const caused = getContext().triggeringAssetEvents(stubOrdersRef);
  return {
    caused: caused.length,
    extra: caused.map((event) => event.extra),
    source: caused.map((event) => event.sourceDagId),
    seen: (await getClient().inletEvents(stubOrdersRef).query()).length,
  };
});

const bundle = new Bundle(...dags);
bundle.register(
  stubEmit,
  stubProduce,
  stubConsume,
  stubQuiet,
  stubRefOut,
  stubEach,
  stubBare,
  stubReact,
);
await bundle.serve();
