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

import { describe, expect, expectTypeOf, it, vi } from "vitest";

import type { ConnectionResult } from "../../src/sdk/client-types.js";
import { ConnectionNotFoundError } from "../../src/sdk/client.js";
import type { TaskClient } from "../../src/sdk/client.js";
import { runInTaskScope } from "../../src/sdk/task.js";
import { Hook, type HookClass } from "../../src/provider/hook.js";
import { scopeWith } from "../sdk/storage-fakes.js";

const CONNECTION: ConnectionResult = {
  id: "aws_default",
  type: "aws",
  login: "key",
  password: "secret",
  extra: '{"region_name":"eu-west-1"}',
};

interface FakeClient {
  readonly name: string;
  readonly region: string;
}

class FakeHook extends Hook<FakeClient> {
  static override readonly connTypes = ["aws"];

  constructor(connId = "aws_default") {
    super(connId);
  }

  async getConn(): Promise<FakeClient> {
    const connection = await this.getConnection();
    const extra = JSON.parse(connection.extra ?? "{}") as { region_name?: string };
    return { name: connection.login ?? "", region: extra.region_name ?? "" };
  }
}

function inTask<T>(client: Partial<TaskClient>, fn: () => Promise<T>): Promise<T> {
  return runInTaskScope(scopeWith(new AbortController().signal, client), fn);
}

describe("Hook", () => {
  it("builds a client from the connection of the running task", async () => {
    const getConnectionOrThrow = vi.fn(async () => CONNECTION);

    const client = await inTask({ getConnectionOrThrow }, () => new FakeHook().getConn());

    expect(client).toEqual({ name: "key", region: "eu-west-1" });
    expect(getConnectionOrThrow).toHaveBeenCalledExactlyOnceWith("aws_default");
  });

  it("reads the connection once per hook, however often it builds a client", async () => {
    const getConnectionOrThrow = vi.fn(async () => CONNECTION);

    await inTask({ getConnectionOrThrow }, async () => {
      const hook = new FakeHook();
      await Promise.all([hook.getConn(), hook.getConn()]);
      await hook.getConn();
    });

    expect(getConnectionOrThrow).toHaveBeenCalledTimes(1);
  });

  it("reads the connection again for a second hook", async () => {
    const getConnectionOrThrow = vi.fn(async (connId: string) => ({ ...CONNECTION, id: connId }));

    await inTask({ getConnectionOrThrow }, async () => {
      await new FakeHook("one").getConn();
      await new FakeHook("two").getConn();
    });

    expect(getConnectionOrThrow.mock.calls).toEqual([["one"], ["two"]]);
  });

  it("keeps the connection ID the hook was built with", () => {
    expect(new FakeHook("other").connId).toBe("other");
    expect(new FakeHook().connId).toBe("aws_default");
  });

  it("does not keep a failed read, so the next call asks again", async () => {
    const getConnectionOrThrow = vi
      .fn<TaskClient["getConnectionOrThrow"]>()
      .mockRejectedValueOnce(new ConnectionNotFoundError("aws_default"))
      .mockResolvedValueOnce(CONNECTION);

    await inTask({ getConnectionOrThrow }, async () => {
      const hook = new FakeHook();
      await expect(hook.getConn()).rejects.toBeInstanceOf(ConnectionNotFoundError);
      await expect(hook.getConn()).resolves.toEqual({ name: "key", region: "eu-west-1" });
    });

    expect(getConnectionOrThrow).toHaveBeenCalledTimes(2);
  });

  it("rejects outside a task, where there is no client to read through", async () => {
    await expect(new FakeHook().getConn()).rejects.toThrow(/getClient\(\) is only available/);
  });

  it("reads the client when the connection is needed, not when the hook is built", async () => {
    const hook = new FakeHook();
    const getConnectionOrThrow = vi.fn(async () => CONNECTION);

    await inTask({ getConnectionOrThrow }, () => hook.getConn());

    expect(getConnectionOrThrow).toHaveBeenCalledTimes(1);
  });

  it("is what a provider registers as a hook class for its connection types", () => {
    expectTypeOf(FakeHook).toExtend<HookClass>();
    expect(FakeHook.connTypes).toEqual(["aws"]);
    expect(Hook.connTypes).toEqual([]);
  });
});
