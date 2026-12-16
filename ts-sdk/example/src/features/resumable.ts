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

// Resumable jobs: a retry reconnects to the job a crashed try started.
//
// `glue_reconnect` and `glue_already_succeeded` run an AWS Glue job and kill the Node process on
// the first try, as an out-of-memory kill would: after the job started for the first task, and
// after it succeeded for the second. The retry finds the stored job run and reconnects to it or
// takes its result, so each job runs once.
//
// `ai_background_resume` and `ai_background_resubmit` run a background LLM job on a mock server
// that fails the first job of each input. The first task has a `resumeFailedJob` hook, so the
// retry resumes the same job. The second has none, so the retry submits a new one.
// `not_durable` sets `durable: false`, which keeps no job ID and no history.
//
// `ts_resumable_stub` is a Python Dag whose stub task runs the same Glue job from a handler.
//
// Setup:
//
// - `aws_default` points at a moto server. Moto must move a Glue job run one state per read, or a
//   run is already SUCCEEDED at its first read:
//   `POST /moto-api/state-manager/set-transition` with model_name `glue::job_run` and transition
//   `{"progression": "manual", "times": 1}`.
// - `pydanticai_default` has the mock server's URL as host and an API key as password. Start the
//   mock with `node tools/mock-llm-job-server.mjs --port 8787`.

import {
  GlueClient,
  CreateJobCommand,
  GetJobCommand,
  GetJobRunCommand,
  StartJobRunCommand,
} from "@aws-sdk/client-glue";
import {
  Bundle,
  Dag,
  executeResumable,
  getClient,
  getContext,
  TaskHandler,
  type ResumableJob,
} from "@apache-airflow/ts-sdk";

export const dag = new Dag("ts_resumable", {
  catchup: false,
  tags: ["typescript", "resumable"],
  queue: "typescript",
  description: "Resumable jobs: a retry reconnects to a Glue job run or a background LLM job.",
});

// Kill the whole Node process on the first try. The retry is a new try of the same task instance.
const dieOnFirstTry = () => {
  if (getContext().ti.tryNumber === 1) process.kill(process.pid, "SIGKILL");
};

async function glue(): Promise<GlueClient> {
  const conn = await getClient().getConnectionOrThrow("aws_default");
  const extra = JSON.parse(conn.extra ?? "{}") as { endpoint_url?: string; region_name?: string };
  return new GlueClient({
    region: extra.region_name ?? "us-east-1",
    endpoint: extra.endpoint_url,
    credentials: { accessKeyId: conn.login ?? "test", secretAccessKey: conn.password ?? "test" },
  });
}

const ACTIVE = new Set(["STARTING", "RUNNING", "STOPPING", "WAITING"]);
const FAILED = new Set(["FAILED", "ERROR", "TIMEOUT", "STOPPED"]);

interface GlueResult {
  readonly jobRunId: string;
  readonly state: string;
}

function glueJob(opts: {
  readonly jobName: string;
  readonly crashAt: "poll" | "result";
}): ResumableJob<string, GlueResult> {
  const job: ResumableJob<string, GlueResult> = {
    async submitJob() {
      const client = await glue();
      // Create the job once: moto replaces a job that CreateJob names again, with its runs.
      const exists = await client.send(new GetJobCommand({ JobName: opts.jobName })).then(
        () => true,
        (error: { name?: string }) => {
          if (error.name !== "EntityNotFoundException") throw error;
          return false;
        },
      );
      if (!exists) {
        await client.send(
          new CreateJobCommand({
            Name: opts.jobName,
            Role: "arn:aws:iam::123456789012:role/glue",
            Command: { Name: "glueetl", ScriptLocation: "s3://example/script.py" },
          }),
        );
      }
      const started = await client.send(new StartJobRunCommand({ JobName: opts.jobName }));
      console.log(`started Glue job run ${started.JobRunId}`);
      return started.JobRunId!;
    },
    async getJobStatus(id) {
      const run = await (
        await glue()
      ).send(new GetJobRunCommand({ JobName: opts.jobName, RunId: id }));
      return run.JobRun!.JobRunState!;
    },
    isJobActive: (status) => ACTIVE.has(status),
    isJobSucceeded: (status) => status === "SUCCEEDED",
    async pollUntilComplete(id) {
      if (opts.crashAt === "poll") dieOnFirstTry();
      for (;;) {
        const status = await job.getJobStatus(id);
        if (status === "SUCCEEDED") return;
        if (FAILED.has(status)) throw new Error(`Glue job run ${id} ended ${status}`);
        await new Promise((resolve) => setTimeout(resolve, 200));
      }
    },
    async getJobResult(id) {
      if (opts.crashAt === "result") dieOnFirstTry();
      return { jobRunId: id, state: await job.getJobStatus(id) };
    },
  };
  return job;
}

dag.task(
  "glue_reconnect",
  () =>
    executeResumable(glueJob({ jobName: "resumable-demo-a", crashAt: "poll" }), {
      externalIdKey: "glue_job_run_id",
    }),
  { retries: 1, retryDelay: 1 },
)();

dag.task(
  "glue_already_succeeded",
  () =>
    executeResumable(glueJob({ jobName: "resumable-demo-b", crashAt: "result" }), {
      externalIdKey: "glue_job_run_id",
    }),
  { retries: 1, retryDelay: 1 },
)();

// A background LLM job on a mock server (`pydanticai_default`: `host` is the base URL, `password`
// the API key). The mock moves a job from queued to in_progress to completed over a few reads.
// It fails the first job of each input that starts with `fail-once`, so the run ID in the prompt
// makes every Dag run fail once.
interface LlmJob {
  readonly id: string;
  readonly status: "queued" | "in_progress" | "completed" | "failed";
  readonly output_text?: string;
}

async function llm(path: string, init: RequestInit = {}): Promise<LlmJob> {
  const conn = await getClient().getConnectionOrThrow("pydanticai_default");
  const response = await fetch(`${conn.host!.replace(/\/$/, "")}${path}`, {
    ...init,
    headers: {
      authorization: `Bearer ${conn.password ?? ""}`,
      "content-type": "application/json",
    },
    signal: getContext().signal,
  });
  if (!response.ok) throw new Error(`${init.method ?? "GET"} ${path} answered ${response.status}`);
  return (await response.json()) as LlmJob;
}

const failOnce = (text: string) => `fail-once ${getContext().ti.runId}: ${text}`;

function llmJob(
  prompt: string,
  options: { readonly canResume: boolean },
): ResumableJob<string, { id: string; text: string }> {
  const job: ResumableJob<string, { id: string; text: string }> = {
    async submitJob() {
      const body = JSON.stringify({ background: true, input: prompt });
      return (await llm("/v1/responses", { method: "POST", body })).id;
    },
    async getJobStatus(id) {
      return (await llm(`/v1/responses/${id}`)).status;
    },
    isJobActive: (status) => status === "queued" || status === "in_progress",
    isJobSucceeded: (status) => status === "completed",
    async pollUntilComplete(id) {
      for (;;) {
        const status = await job.getJobStatus(id);
        if (status === "completed") return;
        if (status === "failed") throw new Error(`LLM job ${id} failed`);
        await new Promise((resolve) => setTimeout(resolve, 200));
      }
    },
    async getJobResult(id) {
      return { id, text: (await llm(`/v1/responses/${id}`)).output_text ?? "" };
    },
  };
  if (options.canResume) {
    // Ask the service to continue the failed response and wait for the same ID again.
    job.resumeFailedJob = async (id) => {
      await llm(`/v1/responses/${id}/resume`, { method: "POST" });
      return id;
    };
  }
  return job;
}

// The first job fails. The job can resume itself, so the retry resumes it under the same ID.
dag.task(
  "ai_background_resume",
  () =>
    executeResumable(llmJob(failOnce("summarise the quarter"), { canResume: true }), {
      externalIdKey: "llm_response_id",
    }),
  { retries: 1, retryDelay: 1 },
)();

// The first job fails, and the job has no way to resume. The retry finds it failed and submits a
// new job, which completes.
dag.task(
  "ai_background_resubmit",
  () =>
    executeResumable(llmJob(failOnce("draft the email"), { canResume: false }), {
      externalIdKey: "llm_response_id",
    }),
  { retries: 1, retryDelay: 1 },
)();

dag.task("not_durable", () =>
  executeResumable(llmJob(`say hello ${getContext().ti.runId}`, { canResume: false }), {
    durable: false,
  }),
)();

// The stub task of `ts_resumable_stub` runs the same Glue job, so a stub TaskHandler keeps its job
// ID and history under its own task instance.
const bundle = new Bundle(dag);
bundle.register(
  new TaskHandler("ts_resumable_stub", "glue_reconnect_stub", () =>
    executeResumable(glueJob({ jobName: "resumable-demo-stub", crashAt: "poll" }), {
      externalIdKey: "glue_job_run_id",
    }),
  ),
);
await bundle.serve();
