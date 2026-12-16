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

// The shape check of a cron expression, shared by the `schedule` of a Dag and the schedule builders.

/** The presets Airflow expands to a cron expression, which includes `@quarterly` croniter lacks. */
export const CRON_PRESETS: ReadonlySet<string> = new Set([
  "@hourly",
  "@daily",
  "@weekly",
  "@monthly",
  "@quarterly",
  "@yearly",
]);

/** Aliases croniter accepts in any case, such as `@Daily`, which Airflow passes to it unexpanded. */
export const CRON_ALIASES: ReadonlySet<string> = new Set([
  "@midnight",
  "@hourly",
  "@daily",
  "@weekly",
  "@monthly",
  "@yearly",
  "@annually",
]);

/**
 * One value in a cron field: a number, `*`, `?`, croniter's `L` and `W`
 * qualifiers, its random `R` with or without a range such as `R(0-29)`, or a
 * three-letter month or weekday name.
 */
const CRON_VALUE = String.raw`(?:\d+[LW]?|[LW]\d+|[*?LWR]|R\(\d+-\d+\)|[A-Z]{3})`;

/** One comma-separated item of a cron field: values joined by `-`, `/` or `#`. */
const CRON_ITEM = new RegExp(`^${CRON_VALUE}(?:[-/#]${CRON_VALUE})*$`, "i");

/**
 * Whether `expression` has the shape croniter accepts: five or six
 * space-separated fields of cron characters, or an `@` alias.
 *
 * A shape check, not a parse: croniter validates the ranges, and repeating that
 * here would be a second implementation to keep in step. What it does catch is
 * prose such as `"every tuesday"`, which would otherwise be written into a Dag
 * that the scheduler then fails to build a timetable for.
 */
export function isCronExpression(expression: string): boolean {
  if (CRON_PRESETS.has(expression) || CRON_ALIASES.has(expression.toLowerCase())) return true;
  const fields = expression.trim().split(/\s+/);
  if (fields.length !== 5 && fields.length !== 6) return false;
  return fields.every((field) => field.split(",").every((item) => CRON_ITEM.test(item)));
}
