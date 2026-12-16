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

// A mock of an LLM "background response" API, for the resumable job example.
//
//   POST /v1/responses              create a job: { id: "resp_<n>", status: "queued", attempts: 1 }
//   GET  /v1/responses/:id          queued -> in_progress on the first read, then completed on a read
//                                   600 ms later. The first job of an input that starts with
//                                   "fail-once" ends "failed" on attempt 1 instead; a job created
//                                   later for the same input completes.
//   POST /v1/responses/:id/resume   attempt 2: status back to "queued" (attempt 2 completes)
//   GET  /_jobs                     every job, for checking counts and attempts
//
// Usage: node mock-llm-job-server.mjs [--port 8787] [--host 127.0.0.1]

import { Buffer } from "node:buffer";
import console from "node:console";
import { createServer } from "node:http";
import process from "node:process";
import { URL } from "node:url";

const COMPLETE_AFTER_MS = 600;

function option(name, fallback) {
  const at = process.argv.indexOf(`--${name}`);
  return at > 0 ? process.argv[at + 1] : fallback;
}

const port = Number(option("port", 8787));
const host = option("host", "127.0.0.1");

const jobs = new Map();

function advance(job) {
  if (job.status === "queued") {
    job.status = "in_progress";
    job.startedAt = Date.now();
  } else if (job.status === "in_progress" && Date.now() - job.startedAt >= COMPLETE_AFTER_MS) {
    if (job.failsOnFirstAttempt && job.attempts === 1) {
      job.status = "failed";
    } else {
      job.status = "completed";
      job.output_text = `echo: ${job.input}`;
    }
  }
}

const view = ({ id, status, attempts, input, output_text }) => ({
  id,
  status,
  attempts,
  input,
  ...(output_text === undefined ? {} : { output_text }),
});

function send(response, status, body) {
  response.writeHead(status, { "content-type": "application/json" });
  response.end(JSON.stringify(body));
}

async function readJson(request) {
  const chunks = [];
  for await (const chunk of request) chunks.push(chunk);
  const text = Buffer.concat(chunks).toString();
  return text ? JSON.parse(text) : {};
}

const server = createServer(async (request, response) => {
  const { pathname } = new URL(request.url, "http://localhost");
  console.log(`${new Date().toISOString()} ${request.method} ${pathname}`);
  try {
    if (request.method === "GET" && pathname === "/_jobs") {
      return send(response, 200, [...jobs.values()].map(view));
    }
    if (request.method === "POST" && pathname === "/v1/responses") {
      const { input = "" } = await readJson(request);
      const failsOnFirstAttempt =
        input.startsWith("fail-once") && ![...jobs.values()].some((other) => other.input === input);
      const job = {
        id: `resp_${jobs.size + 1}`,
        status: "queued",
        attempts: 1,
        input,
        failsOnFirstAttempt,
      };
      jobs.set(job.id, job);
      return send(response, 200, view(job));
    }
    const match = /^\/v1\/responses\/([^/]+)(\/resume)?$/.exec(pathname);
    const job = match && jobs.get(match[1]);
    if (!job) return send(response, 404, { error: "not found" });
    if (request.method === "GET" && !match[2]) {
      advance(job);
      return send(response, 200, view(job));
    }
    if (request.method === "POST" && match[2]) {
      job.attempts = 2;
      job.status = "queued";
      return send(response, 200, view(job));
    }
    return send(response, 405, { error: "method not allowed" });
  } catch (error) {
    return send(response, 500, { error: String(error) });
  }
});

server.listen(port, host, () => console.log(`mock LLM job server on ${host}:${port}`));
