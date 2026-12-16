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

// The client of a callback that runs outside a task's own run. The supervisor that hosts the callback
// serves only reads of Variables, Connections and XComs, so those pass through and every other call
// throws `CallbackClientError` here, rather than waiting for the supervisor to refuse it.

import {
  CallbackClientError,
  type AssetStateStore,
  type TaskClient,
  type TaskStateStore,
} from "../sdk/client.js";
import type { GetXComOpts } from "../sdk/client-types.js";

const reject = (call: string) => async (): Promise<never> => {
  throw new CallbackClientError(call);
};

const throwSync = (call: string) => (): never => {
  throw new CallbackClientError(call);
};

function blockedStore(label: string): TaskStateStore & AssetStateStore {
  return {
    get: reject(`${label}.get()`),
    set: reject(`${label}.set()`),
    delete: reject(`${label}.delete()`),
    clear: reject(`${label}.clear()`),
  };
}

/** Internal: the client of a callback outside a task's own run, over `client` for the calls the supervisor serves. */
export function createCallbackClient(client: TaskClient): TaskClient {
  return {
    getVariable: (key) => client.getVariable(key),
    getVariableOrThrow: (key) => client.getVariableOrThrow(key),
    getXCom: <T = unknown>(opts: GetXComOpts) => client.getXCom<T>(opts),
    getConnection: (connId) => client.getConnection(connId),
    getConnectionOrThrow: (connId) => client.getConnectionOrThrow(connId),
    setVariable: reject("setVariable()"),
    deleteVariable: reject("deleteVariable()"),
    setXCom: reject("setXCom()"),
    getPreviousSuccessfulDagRun: reject("getPreviousSuccessfulDagRun()"),
    setDagRunNote: reject("setDagRunNote()"),
    setRenderedMapIndex: reject("setRenderedMapIndex()"),
    inletEvents: throwSync("inletEvents()"),
    taskStateStore: blockedStore("taskStateStore"),
    assetStateStore: throwSync("assetStateStore()"),
  };
}
