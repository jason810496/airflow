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

import type { JsonValue } from "./client-types.js";
import { isPlainRecord } from "./dag.js";
import {
  ObjectStoragePath,
  OBJECT_STORAGE_PATH_CLASSNAME,
  type ObjectStoragePathEnvelope,
} from "./object-storage-path.js";

/**
 * `value` with every Python serde envelope of a class this SDK knows replaced by the instance it
 * stands for, at any depth, as the runtime does for an XCom pull or an argument binding. An
 * envelope of any other class stays the plain object it arrived as. `value` itself is not changed,
 * and a value with no envelope in it comes back as it is.
 *
 * @throws when an envelope of a known class cannot be read, such as one of a newer version.
 */
export function decodeEnvelopes(value: JsonValue): unknown {
  return decode(value);
}

function decode(value: unknown): unknown {
  if (Array.isArray(value)) {
    const items = value.map(decode);
    return items.every((item, index) => item === value[index]) ? value : items;
  }
  if (!isPlainRecord(value)) return value;
  if (value["__classname__"] === OBJECT_STORAGE_PATH_CLASSNAME) {
    return ObjectStoragePath.fromJSON(value as unknown as ObjectStoragePathEnvelope);
  }
  const entries = Object.entries(value).map(([key, item]) => [key, decode(item)] as const);
  return entries.every(([key, item]) => item === value[key]) ? value : Object.fromEntries(entries);
}
