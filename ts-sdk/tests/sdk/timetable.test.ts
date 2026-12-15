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

import { describe, expect, it } from "vitest";
import { Dag } from "../../src/sdk/dag.js";
import {
  hasTimetableBrand,
  Timetable,
  timetableParseForm,
  type TimetableParseForm,
} from "../../src/sdk/timetable.js";

const FORM: TimetableParseForm = {
  __type: "airflow.timetables.trigger.CronTriggerTimetable",
  __kwargs: { expression: "0 3 * * *", timezone: "UTC", nested: { crons: ["0 3 * * *"] } },
};

describe("Timetable", () => {
  it("hands back the class path and arguments it was built with", () => {
    expect(timetableParseForm(new Timetable(FORM))).toEqual(FORM);
  });

  it("is branded, and a plain object with the same shape is not", () => {
    expect(hasTimetableBrand(new Timetable(FORM))).toBe(true);
    expect(hasTimetableBrand(FORM)).toBe(false);
    expect(hasTimetableBrand("0 3 * * *")).toBe(false);
    expect(hasTimetableBrand(null)).toBe(false);
  });

  it("keeps its own copy, so a later edit of the arguments does not change it", () => {
    const kwargs: { expression: string; crons: string[] } = {
      expression: "0 3 * * *",
      crons: ["0 3 * * *"],
    };
    const timetable = new Timetable({ __type: FORM.__type, __kwargs: kwargs });

    kwargs.expression = "0 4 * * *";
    kwargs.crons.push("0 5 * * *");

    expect(timetableParseForm(timetable).__kwargs).toEqual({
      expression: "0 3 * * *",
      crons: ["0 3 * * *"],
    });
  });

  it("is frozen all the way down", () => {
    const form = timetableParseForm(new Timetable(FORM));

    expect(Object.isFrozen(form)).toBe(true);
    expect(Object.isFrozen(form.__kwargs)).toBe(true);
    expect(Object.isFrozen(form.__kwargs["nested"])).toBe(true);
    expect(() => {
      (form.__kwargs as Record<string, unknown>)["expression"] = "changed";
    }).toThrow(TypeError);
  });

  it("keeps no field an author could read or forge", () => {
    expect(Object.keys(new Timetable(FORM))).toEqual([]);
    expect(JSON.stringify(new Timetable(FORM))).toBe("{}");
  });
});

describe("a Timetable as a Dag schedule", () => {
  it("is recorded in the frozen spec as the same instance", () => {
    const timetable = new Timetable(FORM);

    const dag = new Dag("timetabled", { schedule: timetable });

    expect(dag.spec.schedule).toBe(timetable);
  });

  it("can be shared by two Dags", () => {
    const timetable = new Timetable(FORM);

    const first = new Dag("first", { schedule: timetable });
    const second = new Dag("second", { schedule: timetable });

    expect(first.spec.schedule).toBe(second.spec.schedule);
  });

  it("is accepted among other spec fields, which are still copied", () => {
    const startDate = new Date("2026-01-01T00:00:00Z");

    const dag = new Dag("with_fields", { schedule: new Timetable(FORM), startDate, tags: ["a"] });

    expect(dag.spec.startDate).toEqual(startDate);
    expect(dag.spec.startDate).not.toBe(startDate);
    expect(Object.isFrozen(dag.spec.tags)).toBe(true);
  });

  it("is not mistaken for a class instance that only has its shape", () => {
    class Lookalike {
      readonly __type = FORM.__type;
      readonly __kwargs = FORM.__kwargs;
    }

    expect(() => new Dag("lookalike", { schedule: new Lookalike() as never })).toThrowError(
      /holds a Lookalike, which cannot be recorded/,
    );
  });
});
