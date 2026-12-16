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
import { deepFreezeJson } from "./frozen-json.js";

/**
 * What a bundle writes for a Python callback: the import path of the function or class, the keyword
 * arguments Python calls it with, and the executor of a deadline alert's callback.
 */
export interface PythonCallbackForm {
  readonly path: string;
  readonly kwargs: { readonly [name: string]: JsonValue };
  readonly executor?: string;
}

/** What a bundle writes for a Python callback that runs in the triggerer. */
export interface PythonAsyncCallbackForm {
  readonly path: string;
  readonly kwargs: { readonly [name: string]: JsonValue };
  readonly queue?: string;
}

let syncFormOf: (ref: PythonCallbackRef) => PythonCallbackForm;
let asyncFormOf: (ref: PythonAsyncCallbackRef) => PythonAsyncCallbackForm;

/**
 * A Python callback that runs outside the SDK runtime. It is opaque: build it with `callbackRef()`
 * and pass it as a callback, alone or in a list.
 */
export class PythonCallbackRef {
  readonly kind = "pythonCallbackRef";
  readonly #form: PythonCallbackForm;

  static {
    syncFormOf = (ref) => ref.#form;
  }

  /** @internal Built by `callbackRef()`, never by an author. */
  constructor(form: PythonCallbackForm) {
    brand(this, "PythonCallbackRef");
    this.#form = deepFreezeJson(form);
  }
}

/**
 * A Python callback that runs in the triggerer, for a deadline alert. It is opaque: build it with
 * `asyncCallbackRef()`.
 */
export class PythonAsyncCallbackRef {
  readonly kind = "pythonAsyncCallbackRef";
  readonly #form: PythonAsyncCallbackForm;

  static {
    asyncFormOf = (ref) => ref.#form;
  }

  /** @internal Built by `asyncCallbackRef()`, never by an author. */
  constructor(form: PythonAsyncCallbackForm) {
    brand(this, "PythonAsyncCallbackRef");
    this.#form = deepFreezeJson(form);
  }
}

/** Internal: the form of a reference built by this copy of the package. */
export function pythonCallbackForm(ref: PythonCallbackRef): PythonCallbackForm {
  return syncFormOf(ref);
}

/** Internal: the form of a reference built by this copy of the package. */
export function pythonAsyncCallbackForm(ref: PythonAsyncCallbackRef): PythonAsyncCallbackForm {
  return asyncFormOf(ref);
}

/** Internal: whether `value` is a callback reference of any kind, from any copy of this package. */
export function hasCallbackRefBrand(value: unknown): boolean {
  return hasBrand(value, "PythonCallbackRef") || hasBrand(value, "PythonAsyncCallbackRef");
}
