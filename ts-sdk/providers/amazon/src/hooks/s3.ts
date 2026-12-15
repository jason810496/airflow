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

import { Hook } from "@apache-airflow/ts-sdk";
import type { Operator } from "opendal";

import { globToRegExp, wildcardStart } from "../glob.js";
import { s3Options } from "./connection.js";

/** The `opendal` version this package is tested with. A bundle needs it installed next to it. */
export const OPENDAL_VERSION = "0.49.13";

/** Opens the OpenDAL operator for the S3 options of one bucket. A test passes its own. */
export type OpenBucket = (options: Readonly<Record<string, string>>) => Operator;

export interface S3HookOptions {
  readonly openBucket?: OpenBucket;
}

/** The library client of {@link S3Hook}: one OpenDAL operator for each bucket it is asked for. */
export class S3Client {
  readonly #base: Readonly<Record<string, string>>;
  readonly #open: OpenBucket;
  readonly #buckets = new Map<string, Operator>();

  constructor(base: Readonly<Record<string, string>>, open: OpenBucket) {
    this.#base = base;
    this.#open = open;
  }

  bucket(name: string): Operator {
    let operator = this.#buckets.get(name);
    if (operator === undefined) {
      operator = this.#open({ ...this.#base, bucket: name });
      this.#buckets.set(name, operator);
    }
    return operator;
  }
}

/**
 * Reads and writes S3 objects with the Airflow connection of type `aws`, as Python's `S3Hook`
 * does, through OpenDAL. The helpers keep the names and the results of the Python ones.
 *
 * ```ts
 * const hook = new S3Hook("aws_default");
 * await hook.loadString("hello", "reports/a.txt", "my-bucket", true);
 * const keys = await hook.listKeys("my-bucket", "reports/");
 * ```
 */
export class S3Hook extends Hook<S3Client> {
  static override readonly connTypes = ["aws"];

  readonly #openBucket: OpenBucket | undefined;
  #client: Promise<S3Client> | undefined;

  constructor(connId = "aws_default", options: S3HookOptions = {}) {
    super(connId);
    this.#openBucket = options.openBucket;
  }

  /** The client, built once per hook. A failed build is not kept, so the next call tries again. */
  getConn(): Promise<S3Client> {
    if (this.#client === undefined) {
      const build = this.#connect();
      this.#client = build;
      build.catch(() => {
        if (this.#client === build) this.#client = undefined;
      });
    }
    return this.#client;
  }

  /**
   * The bucket and key of an object. Give `key` as an `s3://bucket/key` URL and no bucket, or a
   * bucket and a key relative to its root.
   */
  static getS3BucketKey(
    bucket: string | null | undefined,
    key: string,
    bucketParam: string,
    keyParam: string,
  ): [string, string] {
    if (bucket === undefined || bucket === null) return S3Hook.parseS3Url(key);
    if (/^[a-z][a-z0-9+.-]*:\/\//i.test(key)) {
      throw new TypeError(
        `If \`${bucketParam}\` is provided, ${keyParam} should be a relative path from root level, ` +
          "rather than a full s3:// url",
      );
    }
    return [bucket, key];
  }

  /** Splits `s3://bucket/key`. The schemes `s3a` and `s3n` are read too. */
  static parseS3Url(url: string): [string, string] {
    const match = /^s3[an]?:\/\/([^/?#]+)\/?([^?#]*)/i.exec(url);
    if (match === null) {
      throw new Error(
        `Please provide a bucket name using a valid format of the form: S3://bucket-name/key-name but provided: "${url}"`,
      );
    }
    return [match[1] ?? "", match[2] ?? ""];
  }

  /**
   * The keys that start with `prefix`. With a `delimiter`, a key whose rest after the prefix holds
   * it is left out, as S3 rolls it up into a common prefix.
   */
  async listKeys(bucket: string, prefix = "", delimiter = ""): Promise<string[]> {
    const operator = (await this.getConn()).bucket(bucket);
    const slash = prefix.lastIndexOf("/");
    const directory = slash === -1 ? "/" : prefix.slice(0, slash + 1);
    const entries = await call(`list s3://${bucket}/${prefix}`, () =>
      operator.list(directory, { recursive: delimiter !== "/" }),
    );
    const keys: string[] = [];
    for (const entry of entries) {
      const key = entry.path();
      if (key.endsWith("/") || !key.startsWith(prefix)) continue;
      if (delimiter !== "" && key.slice(prefix.length).includes(delimiter)) continue;
      keys.push(key);
    }
    return keys;
  }

  async checkForKey(key: string, bucket: string): Promise<boolean> {
    const operator = (await this.getConn()).bucket(bucket);
    return call(`check s3://${bucket}/${key}`, () => operator.exists(key));
  }

  /** Whether a key matches `pattern`, where `*`, `?` and `[seq]` are wildcards. */
  async checkForWildcardKey(pattern: string, bucket: string): Promise<boolean> {
    const matches = globToRegExp(pattern);
    const keys = await this.listKeys(bucket, pattern.slice(0, wildcardStart(pattern)));
    return keys.some((key) => matches.test(key));
  }

  /** The object as text. @throws Error when the key does not exist. */
  async readKey(key: string, bucket: string): Promise<string> {
    const operator = (await this.getConn()).bucket(bucket);
    try {
      return (await operator.read(key)).toString("utf-8");
    } catch (error) {
      if (failureKind(error) === "NotFound") {
        throw new Error(`The key ${key} does not exist in bucket ${bucket}`, { cause: error });
      }
      throw describeFailure(error, `read s3://${bucket}/${key}`);
    }
  }

  /** @throws Error when `replace` is false and the key exists. */
  async loadString(data: string, key: string, bucket: string, replace = false): Promise<void> {
    const operator = (await this.getConn()).bucket(bucket);
    const where = `s3://${bucket}/${key}`;
    if (!replace && (await call(`check ${where}`, () => operator.exists(key)))) {
      throw new Error(`The key ${key} already exists.`);
    }
    await call(`write ${where}`, () => operator.write(key, Buffer.from(data, "utf-8")));
  }

  async #connect(): Promise<S3Client> {
    const base = s3Options(await this.getConnection());
    return new S3Client(base, this.#openBucket ?? (await openDal()));
  }
}

// OpenDAL's message holds the request URL and the response headers. The task gets the reason, and
// the original error stays in `cause`.
const FAILURE = /^(\w+) \(\w+\) at \w+/;
const S3_ERROR = /code: "([^"]+)", message: "([^"]*)"/;
const MAX_REASON = 300;

function failureKind(error: unknown): string | undefined {
  return error instanceof Error ? FAILURE.exec(error.message)?.[1] : undefined;
}

function describeFailure(error: unknown, action: string): unknown {
  const kind = failureKind(error);
  if (kind === undefined || !(error instanceof Error)) return error;
  const s3 = S3_ERROR.exec(error.message);
  const arrow = error.message.indexOf(" => ");
  const reason = s3
    ? `${s3[1]}: ${s3[2]}`
    : arrow === -1
      ? kind
      : error.message.slice(arrow + 4, arrow + 4 + MAX_REASON);
  return new Error(`Could not ${action}: ${reason}`, { cause: error });
}

async function call<T>(action: string, work: () => Promise<T>): Promise<T> {
  try {
    return await work();
  } catch (error) {
    throw describeFailure(error, action);
  }
}

async function openDal(): Promise<OpenBucket> {
  let opendal: typeof import("opendal");
  try {
    opendal = await import("opendal");
  } catch (error) {
    throw new Error(
      `opendal is not installed next to the bundle; run npm install opendal@${OPENDAL_VERSION} --prefix <bundle dir>`,
      { cause: error },
    );
  }
  return (options) => new opendal.Operator("s3", { ...options });
}
