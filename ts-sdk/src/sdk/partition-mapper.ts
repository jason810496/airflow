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
 * What a bundle writes for a partition mapper: the import path of the Python class and the
 * keyword arguments of its constructor. Airflow builds the mapper from it when it parses the Dag.
 */
export interface PartitionMapperParseForm {
  readonly __type: string;
  readonly __kwargs: { readonly [name: string]: JsonValue };
}

let parseFormOf: (mapper: PartitionMapper) => PartitionMapperParseForm;

/**
 * Maps the partition key of an upstream asset event to the keys of a downstream Dag run. It is
 * opaque: pass it where a schedule takes a partition mapper.
 */
export class PartitionMapper {
  readonly #parseForm: PartitionMapperParseForm;

  static {
    parseFormOf = (mapper) => mapper.#parseForm;
  }

  /** @internal Built by the mapper builders of this SDK, never by an author. */
  constructor(parseForm: PartitionMapperParseForm) {
    brand(this, "PartitionMapper");
    this.#parseForm = deepFreezeJson(parseForm);
  }
}

/** Internal: whether `value` carries the PartitionMapper brand, from any copy of this package. */
export function hasPartitionMapperBrand(value: unknown): boolean {
  return hasBrand(value, "PartitionMapper");
}

/** Internal: the form `mapper` takes in the Dag JSON. */
export function partitionMapperParseForm(mapper: PartitionMapper): PartitionMapperParseForm {
  return parseFormOf(mapper);
}
