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

import { brand, hasBrand } from "./brand.js";
import type { JsonValue } from "./client-types.js";

/**
 * What a bundle writes for a timetable other than a cron string: the import path of the Python
 * class and the keyword arguments of its constructor. Airflow builds the timetable from it, so
 * the bundle never has to name a Python object it cannot import.
 */
export interface TimetableParseForm {
  readonly __type: string;
  readonly __kwargs: { readonly [name: string]: JsonValue };
}

let parseFormOf: (timetable: Timetable) => TimetableParseForm;

/**
 * A schedule that a cron string cannot say. It is opaque: pass it as the `schedule` of a Dag.
 */
export class Timetable {
  readonly #parseForm: TimetableParseForm;

  static {
    parseFormOf = (timetable) => timetable.#parseForm;
  }

  /** @internal Built by the schedule builders of this SDK, never by an author. */
  constructor(parseForm: TimetableParseForm) {
    brand(this, "Timetable");
    this.#parseForm = deepFreezeJson(parseForm);
  }
}

/** Internal: whether `value` carries the Timetable brand, from any copy of this package. */
export function hasTimetableBrand(value: unknown): boolean {
  return hasBrand(value, "Timetable");
}

/** Internal: the form `timetable` takes in the Dag JSON. */
export function timetableParseForm(timetable: Timetable): TimetableParseForm {
  return parseFormOf(timetable);
}

function deepFreezeJson<T>(value: T): T {
  if (typeof value !== "object" || value === null) return value;
  const copy: unknown = Array.isArray(value)
    ? value.map((item: unknown) => deepFreezeJson(item))
    : Object.fromEntries(
        Object.entries(value).map(([key, item]) => [key, deepFreezeJson(item as unknown)]),
      );
  return Object.freeze(copy) as T;
}
