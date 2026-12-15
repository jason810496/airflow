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

import type * as OpenDal from "opendal";

/** The buckets of a test, by name. Every `new Operator("s3", { bucket })` of one name returns the same store. */
export const stores = new Map<string, OpenDal.Operator>();

/** The options of every `s3` operator the code under test opened. */
export const opened: Record<string, string>[] = [];

/** `opendal` with an in-memory store in place of each `Operator`, for a test that uses `vi.mock("opendal", ...)`. */
export function memoryOpendal(real: typeof OpenDal): typeof OpenDal {
  const Bucket = function (_scheme: string, options: Record<string, string>) {
    opened.push({ ...options });
    const name = options["bucket"] ?? "";
    let store = stores.get(name);
    if (store === undefined) {
      store = new real.Operator("memory", {});
      stores.set(name, store);
    }
    return store;
  };
  return { ...real, Operator: Bucket as unknown as typeof OpenDal.Operator };
}

/** Clears the stores and the record, which a test does before it starts. */
export function resetBuckets(): void {
  stores.clear();
  opened.length = 0;
}
