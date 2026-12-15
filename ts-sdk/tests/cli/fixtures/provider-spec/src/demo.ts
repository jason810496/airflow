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

// The provider that provider-spec.test.ts reads: arguments of the kinds a spec has to describe.

import { BaseOperator, defineProviderOperator, type JsonValue } from "@apache-airflow/ts-sdk";

export interface GreetArgs {
  readonly greeting: string;
  readonly name?: string | null;
  /** @default "aws_default" */
  readonly connId?: string;
  readonly since?: Date;
  readonly waitSeconds?: number | null;
  readonly mode?: "fast" | "slow";
  readonly tags?: readonly string[];
  readonly options?: Readonly<Record<string, JsonValue>>;
}

class Greet extends BaseOperator<GreetArgs, string> {
  execute({ greeting, name }: GreetArgs): string {
    return `${greeting} ${name ?? ""}`;
  }
}

export const GreetOperator = defineProviderOperator<GreetArgs, string>(
  {
    module: "airflow.providers.ts.demo.operators.greet",
    className: "GreetOperator",
    params: {
      greeting: { name: "greeting", required: true },
      name: { name: "name" },
      connId: { name: "demo_conn_id" },
      since: { name: "since", format: "date-time" },
      waitSeconds: { name: "wait_seconds", format: "duration-seconds" },
      mode: { name: "mode" },
      tags: { name: "tags" },
      options: { name: "options" },
    },
    templateFields: ["greeting", "name", "demo_conn_id"],
  },
  Greet,
);

export interface WaitArgs {
  readonly key: string;
}

class Wait extends BaseOperator<WaitArgs, boolean> {
  execute(): boolean {
    return true;
  }
}

export const WaitSensor = defineProviderOperator<WaitArgs, boolean>(
  {
    module: "airflow.providers.ts.demo.sensors.wait",
    className: "WaitSensor",
    params: { key: { name: "key", required: true } },
    templateFields: ["key"],
    isSensor: true,
    uiColor: "#abcdef",
  },
  Wait,
);
