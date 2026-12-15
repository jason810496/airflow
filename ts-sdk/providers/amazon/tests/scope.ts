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

import { ConnectionNotFoundError, type ConnectionResult } from "@apache-airflow/ts-sdk";

import { runInTaskScope } from "../../../src/sdk/task.js";
import { scopeWith } from "../../../tests/sdk/storage-fakes.js";

export const CONNECTION: ConnectionResult = {
  id: "aws_default",
  type: "aws",
  login: "AKIA",
  password: "secret",
  extra: JSON.stringify({ endpoint_url: "http://localhost:5555", region_name: "eu-west-1" }),
};

/** Runs `run` as a task that can read `connections`, and counts the reads of each. */
export function inTask<T>(
  run: () => Promise<T>,
  connections: Record<string, ConnectionResult> = { aws_default: CONNECTION },
  reads: string[] = [],
): Promise<T> {
  const getConnectionOrThrow = async (connId: string) => {
    reads.push(connId);
    const connection = connections[connId];
    if (connection === undefined) throw new ConnectionNotFoundError(connId);
    return connection;
  };
  return runInTaskScope(scopeWith(new AbortController().signal, { getConnectionOrThrow }), run);
}
