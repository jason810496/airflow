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

import type { ConnectionResult } from "../sdk/client-types.js";
import { getClient } from "../sdk/task.js";

/**
 * Turns an Airflow connection into a client, as a Python hook does. Build one inside a task, and
 * let it go when the task ends: a hook keeps no state between tasks.
 *
 * ```ts
 * class S3Hook extends Hook<S3Client> {
 *   static override readonly connTypes = ["aws"];
 *
 *   constructor(connId = "aws_default") {
 *     super(connId);
 *   }
 *
 *   async getConn(): Promise<S3Client> {
 *     const conn = await this.getConnection();
 *     return new S3Client({
 *       region: "us-east-1",
 *       credentials: { accessKeyId: conn.login ?? "", secretAccessKey: conn.password ?? "" },
 *     });
 *   }
 * }
 * ```
 *
 * `getConn()` keeps the Python hook's name, because `getClient()` already returns the Airflow client.
 */
export abstract class Hook<TClient> {
  /** The Python `conn_type` values this hook accepts. */
  static readonly connTypes: readonly string[] = [];

  /** The ID of the Airflow connection this hook reads. */
  readonly connId: string;

  #connection: Promise<ConnectionResult> | undefined;

  protected constructor(connId: string) {
    this.connId = connId;
  }

  /**
   * Reads the connection through the running task's client, once per hook. A read that failed is
   * not kept, so the next call asks again.
   *
   * @throws {@link Exceptions!ConnectionNotFoundError | ConnectionNotFoundError} when the connection does not exist.
   */
  protected getConnection(): Promise<ConnectionResult> {
    if (this.#connection === undefined) {
      const read = Promise.resolve().then(() => getClient().getConnectionOrThrow(this.connId));
      this.#connection = read;
      read.catch(() => {
        if (this.#connection === read) this.#connection = undefined;
      });
    }
    return this.#connection;
  }

  /** Returns the library client, as Python's `get_conn()` does. */
  abstract getConn(): Promise<TClient>;
}

/** A hook class, as a provider registers it for a `conn_type`. */
export type HookClass = (new (connId?: string) => Hook<unknown>) & {
  readonly connTypes: readonly string[];
};
