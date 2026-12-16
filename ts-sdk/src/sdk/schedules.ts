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

// Builders for the schedules a cron string cannot say, each a `Timetable` to pass as the `schedule`
// of a Dag. A builder sends the import path of the Python class and its constructor arguments, and
// Airflow constructs it when it parses the Dag, so the SDK copies no class's own serialization.

import { readAssetExpression, type AssetExpression } from "./assets.js";
import { isPlainRecord } from "./dag.js";
import { describeType } from "./plain-json.js";
import { Timetable } from "./timetable.js";

/** What {@link asset} takes besides the condition. */
export interface AssetScheduleOptions {
  /**
   * Whether one Dag run consumes every event that has queued. Left out, it takes Airflow's
   * default: `[scheduler] batch_asset_events`, which is on for a condition that combines assets
   * with `and`. `false` is an error for such a condition.
   */
  readonly batchAssetEvents?: boolean;
}

/** Run the Dag when the asset condition is met. */
export function asset(condition: AssetExpression, options: AssetScheduleOptions = {}): Timetable {
  const { form, requiresBatching } = readAssetExpression(condition, "schedules.asset() condition");
  if (!isPlainRecord(options)) {
    throw new Error(`schedules.asset() options must be an object, not ${describeType(options)}`);
  }
  for (const key of Reflect.ownKeys(options)) {
    if (key !== "batchAssetEvents") {
      throw new Error(`Unknown option "${String(key)}" for schedules.asset()`);
    }
  }
  const batch = options.batchAssetEvents;
  if (batch !== undefined && typeof batch !== "boolean") {
    throw new Error("schedules.asset() batchAssetEvents must be true or false");
  }
  if (batch === false && requiresBatching) {
    throw new Error(
      "schedules.asset() cannot set batchAssetEvents to false for a condition that combines " +
        "assets with and(), which needs the events of every asset batched",
    );
  }
  return new Timetable({
    __type: "airflow.timetables.simple.AssetTriggeredTimetable",
    __kwargs: { assets: form, ...(batch !== undefined && { batch_asset_events: batch }) },
  });
}
