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

// Shell-style patterns as Python's `fnmatch` reads them: `*` matches any run of characters, `?` one
// character, `[seq]` one character of `seq` and `[!seq]` one that is not. A `/` is an ordinary
// character, so `*` crosses it.

/** The index of the first character of `pattern` that is a wildcard, or the pattern's length. */
export function wildcardStart(pattern: string): number {
  const found = pattern.search(/[[*?]/);
  return found === -1 ? pattern.length : found;
}

/** A regular expression that matches the whole of what `pattern` matches. */
export function globToRegExp(pattern: string): RegExp {
  let source = "";
  for (let i = 0; i < pattern.length; i += 1) {
    const char = pattern.charAt(i);
    if (char === "*") {
      source += ".*";
    } else if (char === "?") {
      source += ".";
    } else if (char === "[") {
      let end = i + 1;
      if (pattern.charAt(end) === "!") end += 1;
      if (pattern.charAt(end) === "]") end += 1;
      while (end < pattern.length && pattern.charAt(end) !== "]") end += 1;
      if (end >= pattern.length) {
        source += "\\[";
      } else {
        const members = pattern.slice(i + 1, end).replace(/[\\\]]/g, "\\$&");
        source += members.startsWith("!") ? `[^${members.slice(1)}]` : `[${members}]`;
        i = end;
      }
    } else {
      source += char.replace(/[.+^${}()|\\\]]/g, "\\$&");
    }
  }
  return new RegExp(`^${source}$`, "s");
}
