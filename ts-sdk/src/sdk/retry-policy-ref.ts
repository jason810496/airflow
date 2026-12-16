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
import type { JsonObject } from "./client-types.js";
import { deepFreezeJson } from "./frozen-json.js";

/**
 * What a bundle sends for a retry policy that Python evaluates: the import path of the policy and
 * the keyword arguments the Python side calls it with.
 */
export interface PythonRetryPolicyForm {
  readonly path: string;
  readonly kwargs: Readonly<JsonObject>;
}

let formOf: (ref: PythonRetryPolicyRef) => PythonRetryPolicyForm;

/**
 * A retry policy that runs in Python. It is opaque: build it with `retryPolicyRef()` and pass it as
 * a `retryPolicy`, alone or in a chain.
 */
export class PythonRetryPolicyRef {
  readonly #form: PythonRetryPolicyForm;

  static {
    formOf = (ref) => ref.#form;
  }

  /** @internal Built by `retryPolicyRef()`, never by an author. */
  constructor(form: PythonRetryPolicyForm) {
    brand(this, "PythonRetryPolicyRef");
    this.#form = deepFreezeJson(form);
  }
}

/** Internal: whether `value` carries the PythonRetryPolicyRef brand, from any copy of this package. */
export function hasPythonRetryPolicyRefBrand(value: unknown): boolean {
  return hasBrand(value, "PythonRetryPolicyRef");
}

/** Internal: the path and arguments of a reference built by this copy of the package. */
export function pythonRetryPolicyForm(ref: PythonRetryPolicyRef): PythonRetryPolicyForm {
  return formOf(ref);
}
