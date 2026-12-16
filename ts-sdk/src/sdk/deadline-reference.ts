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

import { brand, DUPLICATE_COPY_HINT, hasBrand } from "./brand.js";
import type { JsonValue } from "./client-types.js";
import { deepFreezeJson } from "./frozen-json.js";
import { describeType } from "./plain-json.js";

/** What a bundle writes for the time a deadline alert counts from. */
export type DeadlineReferenceForm =
  | { readonly kind: "dag_run_logical_date" | "dag_run_queued_at" }
  | { readonly kind: "fixed_datetime"; readonly at: string }
  | { readonly kind: "average_runtime"; readonly max_runs?: number; readonly min_runs?: number }
  | {
      readonly kind: "python";
      readonly path: string;
      readonly kwargs: { readonly [name: string]: JsonValue };
    };

let formOf: (ref: DeadlineReference) => DeadlineReferenceForm;

/**
 * The time a deadline alert counts its interval from. It is opaque: build one with the `deadlines`
 * module, or with `deadlineReferenceRef()` for a class that a plugin registers.
 */
export class DeadlineReference {
  readonly kind = "deadlineReference";
  readonly #form: DeadlineReferenceForm;

  static {
    formOf = (ref) => ref.#form;
  }

  /** @internal Built by the `deadlines` module and `deadlineReferenceRef()`, never by an author. */
  constructor(form: DeadlineReferenceForm) {
    brand(this, "DeadlineReference");
    this.#form = deepFreezeJson(form);
  }
}

/** Internal: the form of `value`, a deadline reference. `label` names `value` in an error. */
export function readDeadlineReference(value: unknown, label: string): DeadlineReferenceForm {
  if (value instanceof DeadlineReference) return formOf(value);
  if (hasBrand(value, "DeadlineReference")) throw new Error(`${label} ${DUPLICATE_COPY_HINT}`);
  throw new Error(
    `${label} must come from the deadlines module or deadlineReferenceRef(), not ${describeType(value)}`,
  );
}

/** Internal: whether `value` is a deadline reference, from any copy of this package. */
export function hasDeadlineReferenceBrand(value: unknown): boolean {
  return hasBrand(value, "DeadlineReference");
}
