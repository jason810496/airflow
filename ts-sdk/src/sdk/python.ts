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

// References to Python classes a bundle cannot import: a timetable or a partition mapper that a
// plugin registers, and the trigger of an asset watcher. A reference sends the import path of the
// class and the arguments of its constructor, and Airflow constructs the class when it parses the
// Dag, in a Python process of its own. A timetable or a partition mapper reference takes only a
// class a plugin registers, because Airflow reads the arguments of its own classes in a plainer
// form, which the builders of this SDK write. A trigger reference takes a `BaseEventTrigger`.

import { checkOptions } from "./assets.js";
import { PartitionMapper } from "./partition-mapper.js";
import { checkImportPath, encodePythonKwargs, type PythonKwargs } from "./python-kwargs.js";
import { Timetable } from "./timetable.js";
import { TriggerRef } from "./trigger-ref.js";

/** What {@link triggerRef} takes besides the class and its arguments. */
export interface TriggerRefOptions {
  /** The triggerer queue the trigger runs on. Default: the trigger's own, else none. */
  readonly queue?: string;
}

const CORE_TIMETABLES = "airflow.timetables.";
const CORE_PARTITION_MAPPERS = "airflow.partition_mappers.";

function checkPluginPath(label: string, path: string, corePrefix: string): string {
  const checked = checkImportPath(label, path);
  if (checked.startsWith(corePrefix)) {
    throw new Error(
      `${label} takes a class that a plugin registers, not "${checked}", a class that Airflow ` +
        "ships. Use the matching builder of this SDK instead",
    );
  }
  return checked;
}

/**
 * A timetable class that a plugin registers, with the arguments of its constructor. Pass it as the
 * `schedule` of a Dag. A timetable that Airflow ships has a builder in `schedules`, so a path under
 * `airflow.timetables` is an error.
 */
export function timetableRef(path: string, kwargs?: PythonKwargs): Timetable {
  const label = "timetableRef()";
  return new Timetable({
    __type: checkPluginPath(label, path, CORE_TIMETABLES),
    __kwargs: encodePythonKwargs(kwargs, label),
  });
}

/**
 * A partition mapper class that a plugin registers, with the arguments of its constructor. A
 * mapper that Airflow ships has its own builder, so a path under `airflow.partition_mappers` is an
 * error.
 */
export function partitionMapperRef(path: string, kwargs?: PythonKwargs): PartitionMapper {
  const label = "partitionMapperRef()";
  return new PartitionMapper({
    __type: checkPluginPath(label, path, CORE_PARTITION_MAPPERS),
    __kwargs: encodePythonKwargs(kwargs, label),
  });
}

/**
 * A `BaseEventTrigger` class with the arguments of its constructor, for the `trigger` of an
 * `AssetWatcher`.
 */
export function triggerRef(
  path: string,
  kwargs?: PythonKwargs,
  options: TriggerRefOptions = {},
): TriggerRef {
  const label = "triggerRef()";
  const { queue } = checkOptions(label, options, ["queue"]);
  if (queue !== undefined && (typeof queue !== "string" || queue.trim() === "")) {
    throw new Error(`${label} queue must be a non-empty string`);
  }
  return new TriggerRef({
    classpath: checkImportPath(label, path),
    kwargs: encodePythonKwargs(kwargs, label),
    ...(queue !== undefined && { queue }),
  });
}
