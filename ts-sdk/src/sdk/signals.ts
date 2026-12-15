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
 * Throw this to fail a sensor that ran past its timeout. The task fails and is not retried, as
 * Python's `AirflowSensorTimeout` does.
 */
export class SensorTimeoutError extends Error {
  constructor(message = "Sensor timed out") {
    super(message);
    this.name = "SensorTimeoutError";
  }
}

/**
 * Internal: thrown to end the run and have Airflow run the task again at `date`. The runtime
 * reports it as `RescheduleTask`, with no XCom push and no `postExecute`.
 */
export class RescheduleSignal extends Error {
  constructor(readonly date: Date) {
    super(`Task asked to be rescheduled at ${date.toISOString()}`);
    this.name = "RescheduleSignal";
  }
}
