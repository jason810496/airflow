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

/** The size of a chunk the SDK reads or writes at a time. */
export const CHUNK_SIZE = 1024 * 1024;

/** `stream` as it is, except that it errors with the signal's reason once the signal aborts. */
export function guardReadable(
  stream: ReadableStream<Uint8Array>,
  signal: AbortSignal,
): ReadableStream<Uint8Array> {
  const reader = stream.getReader();
  return new ReadableStream<Uint8Array>(
    {
      pull: async (controller) => {
        if (signal.aborted) {
          await reader.cancel(signal.reason).catch(() => undefined);
          throw signal.reason;
        }
        const { done, value } = await reader.read();
        if (done) controller.close();
        else controller.enqueue(value);
      },
      cancel: (reason) => reader.cancel(reason),
    },
    { highWaterMark: 0 },
  );
}

/**
 * `stream` as it is, except that a write or a close after the signal aborts aborts the
 * underlying stream, which commits nothing, and errors with the signal's reason.
 */
export function guardWritable(
  stream: WritableStream<Uint8Array>,
  signal: AbortSignal,
): WritableStream<Uint8Array> {
  const writer = stream.getWriter();
  const failIfAborted = async () => {
    if (!signal.aborted) return;
    await writer.abort(signal.reason).catch(() => undefined);
    throw signal.reason;
  };
  return new WritableStream<Uint8Array>({
    write: async (chunk) => {
      await failIfAborted();
      await writer.write(chunk);
    },
    close: async () => {
      await failIfAborted();
      await writer.close();
    },
    abort: (reason) => writer.abort(reason),
  });
}

export async function readAll(stream: ReadableStream<Uint8Array>): Promise<Uint8Array> {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      chunks.push(value);
      size += value.byteLength;
    }
  } catch (error) {
    await reader.cancel(error).catch(() => undefined);
    throw error;
  }
  const bytes = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
}

/** Write `data` in chunks and close the stream; a failure aborts it instead. */
export async function writeAll(
  stream: WritableStream<Uint8Array>,
  data: Uint8Array,
): Promise<void> {
  const writer = stream.getWriter();
  try {
    for (let offset = 0; offset < data.byteLength; offset += CHUNK_SIZE) {
      await writer.write(data.subarray(offset, offset + CHUNK_SIZE));
    }
    await writer.close();
  } catch (error) {
    await writer.abort(error).catch(() => undefined);
    throw error;
  }
}
