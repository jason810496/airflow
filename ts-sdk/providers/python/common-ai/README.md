<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# @apache-airflow/providers-python-common-ai

The operators and sensors of `apache-airflow-providers-common-ai` 1.3.0, for a Dag written with
[`@apache-airflow/ts-sdk`](https://www.npmjs.com/package/@apache-airflow/ts-sdk).

A binding has no task body. It records the Python operator and its arguments in the Dag.
A Python worker that has `apache-airflow-providers-common-ai` installed runs the operator.
Such a task takes `[operators] default_queue`, not the Dag's queue. Set `queue` in its task
options when no Python worker serves that queue.

```ts
import { Dag } from "@apache-airflow/ts-sdk";
import { AgentOperator } from "@apache-airflow/providers-python-common-ai/operators/agent";

const dag = new Dag("example");
dag.task("my_task", AgentOperator({ /* ... */ }))();
```

A module mirrors the Python module of the same path, and an argument is the Python argument in
camel case. A template field takes a Jinja template, or the result of another task. A `datetime`
is a `Date`, and a `timedelta` is a number of seconds.

This package is generated. To change it, regenerate the operator spec and then the package:

```bash
python3 scripts/ci/lang_sdk_providers/generate_operator_specs.py --allow-list common.ai
pnpm --dir ts-sdk run generate:providers
```

## Operators

| Operator | Module |
| --- | --- |
| `AgentOperator` | `@apache-airflow/providers-python-common-ai/operators/agent` |
| `DocumentLoaderOperator` | `@apache-airflow/providers-python-common-ai/operators/document_loader` |
| `LlamaIndexEmbeddingOperator` | `@apache-airflow/providers-python-common-ai/operators/llamaindex_embedding` |
| `LlamaIndexRetrievalOperator` | `@apache-airflow/providers-python-common-ai/operators/llamaindex_retrieval` |
| `LLMOperator` | `@apache-airflow/providers-python-common-ai/operators/llm` |
| `LLMBatchOperator` | `@apache-airflow/providers-python-common-ai/operators/llm_batch` |
| `LLMBranchOperator` | `@apache-airflow/providers-python-common-ai/operators/llm_branch` |
| `LLMFileAnalysisOperator` | `@apache-airflow/providers-python-common-ai/operators/llm_file_analysis` |
| `LLMSchemaCompareOperator` | `@apache-airflow/providers-python-common-ai/operators/llm_schema_compare` |
| `LLMSQLQueryOperator` | `@apache-airflow/providers-python-common-ai/operators/llm_sql` |
| `MCPToolOperator` | `@apache-airflow/providers-python-common-ai/operators/mcp` |
