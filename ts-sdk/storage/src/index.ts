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

import type { StorageBackend } from "@apache-airflow/ts-sdk";

import { openDalBackend } from "./backend.js";
import { azdls } from "./services/azdls.js";
import { gcs } from "./services/gcs.js";
import { memory } from "./services/memory.js";
import { s3 } from "./services/s3.js";

export { openDalBackend, OPENDAL_VERSION, type OpenDalService } from "./backend.js";
export { ServiceConfigError } from "./connection.js";
export { azdls } from "./services/azdls.js";
export { gcs } from "./services/gcs.js";
export { memory } from "./services/memory.js";
export { s3 } from "./services/s3.js";

/** What `@apache-airflow/ts-sdk` registers when a path needs a backend no one registered. */
export const backends: readonly StorageBackend[] = [s3, memory, gcs, azdls].map((service) =>
  openDalBackend(service),
);
