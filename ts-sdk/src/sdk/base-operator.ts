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

/**
 * An operator written as a class, the counterpart of a Python `BaseOperator` subclass.
 *
 * The runtime creates one instance for each task run, so the hooks share state through instance
 * fields. Each hook takes only the task's arguments. Read the context with `getContext()` and the
 * client with `getClient()`.
 *
 * ```ts
 * class Scale extends BaseOperator<{ base: number; factor: number }, number> {
 *   execute({ base, factor }: { base: number; factor: number }) {
 *     return base * factor;
 *   }
 * }
 * ```
 *
 * An error in any hook fails the task, or retries it, and pushes no XCom.
 *
 * Define `onKill()` to cancel work `execute` started elsewhere, such as a remote job, when Airflow
 * stops the task or its `executionTimeout` passes.
 */
export abstract class BaseOperator<TArgs = void, TResult = unknown> {
  /**
   * The task's work, and the only hook that runs under `executionTimeout`. A result other than
   * `undefined` or `null` is pushed as the `return_value` XCom after `postExecute`.
   */
  abstract execute(args: TArgs): TResult | Promise<TResult>;
  /** Runs before `execute`. */
  preExecute?(args: TArgs): void | Promise<void>;
  /** Runs after `execute` returned. It gets the arguments only, not the result. */
  postExecute?(args: TArgs): void | Promise<void>;
  /**
   * Runs once, with `getContext().signal` already aborted, when Airflow stops the task or its
   * `executionTimeout` passes. `execute` may still be running, so read what it stored in instance
   * fields. It does not run when the task finishes or fails on its own. The task reports its
   * result after `onKill` returns, so finish within `[core] killed_task_cleanup_time`, or Airflow
   * kills the process. An error from `onKill` is logged and does not change how the task ends.
   */
  onKill?(): void | Promise<void>;
}
