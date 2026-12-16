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

/**
 * What a bundle writes for the trigger of an asset watcher: the import path of the Python trigger
 * class, the keyword arguments of its constructor and the triggerer queue. Airflow constructs the
 * trigger when it parses the Dag, so the bundle never imports Python code.
 */
export interface TriggerRefForm {
  readonly classpath: string;
  readonly kwargs: { readonly [name: string]: JsonValue };
  readonly queue?: string;
}

let formOf: (ref: TriggerRef) => TriggerRefForm;

/**
 * A Python trigger an asset watcher waits on. It is opaque: pass it as the `trigger` of an
 * `AssetWatcher`.
 */
export class TriggerRef {
  readonly #form: TriggerRefForm;

  static {
    formOf = (ref) => ref.#form;
  }

  /** @internal Built by `triggerRef()`, never by an author. */
  constructor(form: TriggerRefForm) {
    brand(this, "TriggerRef");
    this.#form = deepFreezeJson(form);
  }
}

/** Internal: the form of `value`, a trigger reference. `label` names `value` in an error. */
export function readTriggerRef(value: unknown, label: string): TriggerRefForm {
  if (value instanceof TriggerRef) return formOf(value);
  if (hasBrand(value, "TriggerRef")) throw new Error(`${label} ${DUPLICATE_COPY_HINT}`);
  throw new Error(`${label} must come from triggerRef(), not ${describeType(value)}`);
}
