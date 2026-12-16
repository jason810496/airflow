# AIP-XX Providers Across Language SDKs

## Status

| | |
| --- | --- |
| **State** | Draft |
| **Discussion Thread** | |
| **Vote Thread** | |
| **Vote Result Thread** | |
| **Progress Tracking (PR/GitHub Project/Issue Label)** | [#79053](https://github.com/apache/airflow/pull/79053) |
| **Date Created** | 2026-12-16 |
| **Version Released** | |
| **Authors** | Jason Liu ([@jason810496](https://github.com/jason810496)) |

## Motivation

Airflow's providers, and the wide range of tools they connect to, are one of its biggest strengths, so the TypeScript,
Go and Java SDKs should support providers out of the box as well.

## What change do you propose to make?

Providers work in both directions across languages:

1. **A TypeScript, Go or Java Dag uses a Python provider.** Each SDK gets a generated binding package per Python
   provider. The task runs on a Python worker, as any Python operator does.
2. **A provider is written in TypeScript, Go or Java, and any Dag uses it.** Python and the other SDKs get generated
   binding packages. The task runs on the implementing SDK's runtime.

A provider is implemented once, in one language. Every other language gets a generated binding that only describes
the task, and the task always runs where the provider is implemented:

| | Provider implemented in Python | Provider implemented in TypeScript (example) |
| --- | --- | --- |
| Python Dag | the provider itself | generated binding |
| TypeScript Dag | generated binding | native package |
| Go Dag | generated binding | generated binding |
| Java Dag | generated binding | generated binding |
| Task runs on | Python worker | TypeScript runtime, started by the TypeScript coordinator |

Bindings come from one `operator-spec.json` per provider. It is committed next to the provider, and a prek hook
regenerates the bindings when it changes:

```
provider code (any language)
  prek: spec export  ->  operator-spec.json   class paths, argument JSON Schema, template_fields
  prek: generators   ->  Python binding | TypeScript binding | Go binding | Java binding
```

Operators keep their Python class path, class name and argument names in every language, so docs and examples carry
over.

Bindings are typed. Each argument gets its language's type from the spec, so a wrong argument shows up when the Dag
project is type checked or compiled, before the Dag is deployed. A binding accepts only arguments that JSON can hold.
An operator with a required argument that JSON cannot hold is left out of the binding package, and an optional
argument that JSON cannot hold is left out of the operator's arguments.

### Example: a TypeScript Dag using the Python Amazon provider

```ts
import { Dag } from "@apache-airflow/ts-sdk";
import { S3CreateObjectOperator } from "@apache-airflow/providers-python-amazon/aws/operators/s3";

const dag = new Dag("store_report", { queue: "typescript" });
const report = dag.task("build_report", async (): Promise<string> => JSON.stringify({ total: 120 }));
dag.task(
  "write_report",
  S3CreateObjectOperator({ s3Bucket: "reports", s3Key: "runs/{{ run_id }}.json", data: report }),
);
```

`build_report` runs on the TypeScript worker and `write_report` runs on a Python worker. The report reaches the
Python task through XCom.

### Example: a Python Dag using a Playwright provider written in TypeScript

```python
from airflow.providers.ts.playwright.operators.test import PlaywrightTestOperator

PlaywrightTestOperator(
    task_id="smoke_checkout",
    test_dir="e2e",
    grep="@checkout",
    base_url="{{ var.value.shop_url }}",
    queue="typescript",
)
```

The Python class only serializes its arguments. The TypeScript coordinator runs the operator with Playwright.

### Escape hatch: any operator by its class path

Bindings cover the operators of released providers. For an operator without a binding, such as one from a newer
provider version or a custom operator in the worker image, each SDK can name the operator by its Python class path.
The class path can point to an operator implemented in any language, so a Go Dag can use an operator implemented in
TypeScript the same way. Each SDK has `useOperator` in its root package:

| Dag in | Escape hatch |
| --- | --- |
| TypeScript | `useOperator(classpath, kwargs)` from `@apache-airflow/ts-sdk` |
| Go | `airflow.UseOperator(classpath, kwargs)` from `github.com/apache/airflow/go-sdk/airflow` |
| Java | `OperatorTask.useOperator(classpath, kwargs)` from `org.apache.airflow.sdk` |
| Python | `use_operator(classpath, kwargs, task_id=..., ...)` from `airflow.sdk`, for an operator implemented in a Lang SDK |

```ts
import { useOperator } from "@apache-airflow/ts-sdk";

dag.task(
  "write_report",
  useOperator("airflow.providers.amazon.aws.operators.s3.S3CreateObjectOperator", {
    s3_bucket: "reports",
    s3_key: "runs/{{ run_id }}.json",
    data: report,
  }),
);
```

```python
from airflow.sdk import use_operator

use_operator(
    "airflow.providers.ts.playwright.operators.test.PlaywrightTestOperator",
    {"test_dir": "e2e", "grep": "@checkout"},
    task_id="smoke_checkout",
    queue="typescript",
)
```

The escape hatch writes the same task as a binding, so switching to a binding later changes only the Dag code.
Arguments take their Python names, and nothing checks them before the task runs: a wrong class path, argument name or
value type fails the task when it starts. The task's queue must be one that the implementing runtime serves.

### Candidate providers

A provider implemented in a Lang SDK is worth adding only when that language's library gives users something the
Python provider cannot. Airflow does not re-implement its Python providers in other languages.

| SDK | Provider (library) | Why users care |
| --- | --- | --- |
| TypeScript | Playwright | Reuse existing browser test suites and page objects for scraping, synthetic checks or deploy gates |
| TypeScript | Vercel AI SDK | Schedule the agents and tools an app team already wrote in TypeScript, with no re-implementation in Python |
| Java | JDBC (vendor drivers) | Oracle, DB2 on z/OS, Teradata and SAP HANA with the vendor driver jar, and no Python-to-JVM bridge |
| Java | Kafka (kafka-clients, Schema Registry serdes) | Typed, schema-checked, exactly-once produce with built-in Avro and Protobuf serdes |
| Go | Helm (Helm SDK) | Install, upgrade, test and roll back releases in process, with no `helm` CLI in the image |

### Package Naming

A native package has no language segment. A binding names the language that implements the provider:

| Implemented in | Python | TypeScript | Go | Java |
| --- | --- | --- | --- | --- |
| Python (`amazon`) | `apache-airflow-providers-amazon`<br>(native, no `python` segment) | `@apache-airflow/providers-python-amazon` | `github.com/apache/airflow/go-sdk/providers/python/amazon` | `org.apache.airflow:airflow-provider-python-amazon` |
| TypeScript (`playwright`) | `apache-airflow-providers-ts-playwright` | `@apache-airflow/providers-playwright`<br>(native, no `ts` segment) | `github.com/apache/airflow/go-sdk/providers/ts/playwright` | `org.apache.airflow:airflow-provider-ts-playwright` |

The bindings in each row carry the implementing language, `python` or `ts`.

### Installation

Users install each half where it runs:

| Used from | Install |
| --- | --- |
| A Dag in the implementing language | A dependency of the Dag project. Workers need nothing more |
| A Dag in another language | The binding in the Dag project, plus the provider on the workers that run its tasks (see below) |

Where the provider goes depends only on the language it is implemented in, whatever the Dag's language:

| Provider implemented in | Install on the workers that run its tasks | `[sdk] coordinators` entry |
| --- | --- | --- |
| Python | `pip install apache-airflow-providers-amazon==9.42.0` | None |
| TypeScript | `npm install --prefix /opt/airflow/ts @apache-airflow/ts-sdk @apache-airflow/providers-playwright` | `{"ts": {"classpath": "airflow.sdk.coordinators.node.NodeCoordinator", "kwargs": {"node_modules_path": "/opt/airflow/ts/node_modules"}}}` |
| Go | The SDK's runner at `/opt/airflow/go-providers/airflow-provider-runner`, and each provider's executable in its own directory, such as `/opt/airflow/go-providers/helm/airflow-provider-helm` | `{"go": {"classpath": "airflow.sdk.coordinators.executable.ExecutableCoordinator", "kwargs": {"go_providers_path": "/opt/airflow/go-providers"}}}` |
| Java | The SDK jars in `/opt/airflow/java-providers/sdk/`, and each provider's jars in their own directory, such as `/opt/airflow/java-providers/jdbc/` | `{"java": {"classpath": "airflow.sdk.coordinators.java.JavaCoordinator", "kwargs": {"java_providers_path": "/opt/airflow/java-providers"}}}` |

For a provider implemented in a Lang SDK, `[sdk] queue_to_coordinator` routes the language's queue to that
coordinator, as it does for any Lang SDK task.

Hooks do not cross languages. A task in any language reads the same Airflow connection through a hook in its own
language. Connection types and their UI forms stay in Python, so a provider implemented in a Lang SDK that adds a
connection type declares it in its Python binding.

The API server shows that connection form only when the Python binding is installed there. The binding is optional
for the API server: without it, users still create the connection with the CLI, the REST API or an environment
variable, and tasks read it as usual.

## Provider Registry

The [Provider Registry](https://airflow.apache.org/registry/) lists Python providers only today. With this AIP it
lists every provider once, shows the language it is implemented in, and shows how to install and import it from each
language.

The provider list gets a language filter, and each card shows the languages a provider can be used from:

![Provider list with a language filter](images/registry-providers-list.png)

A Python provider's page shows the TypeScript, Go and Java bindings, with install commands and imports per language:

![Amazon provider page with the TypeScript tab selected](images/registry-provider-amazon.png)

The page of a provider implemented in a Lang SDK shows the native package and the generated bindings:

![Playwright provider page with the Python tab selected](images/registry-provider-ts-playwright.png)

## Open item: release cadence

Who releases the generated bindings and the native packages of providers implemented in a Lang SDK, and how they fit the
provider release waves:

- **Option A:** the provider release manager generates and publishes every binding and native package in
  the same provider wave.
- **Option B:** the provider release manager commits the specs only. A Lang SDK release manager releases bindings and
  native packages on their own cadence, such as every two or three provider waves, or when needed.

Either option also decides who maintains providers implemented in a Lang SDK in the community. Option B amends
decision 8 of ADR-0009. The escape hatch works with any provider version, so a Dag never waits for a binding release.

## Considerations

### Are there any downsides to this change?

- Using a provider from another language takes two installs: the binding in the Dag project, and the
  provider where its tasks run.
- A Lang SDK hook cannot add a connection form without a Python binding.
- A task that uses a provider from another language cannot be mapped, and its operator does not see the Dag's task
  groups.
- Two providers in one Dag artifact that need different versions of one library may conflict. How each SDK handles
  this is left as a trade-off to decide during implementation.

### Which users are affected, and how?

Only users who opt in. Existing Python Dags and providers are unchanged, and no database migration is needed. The
Execution API run context gets one optional field that carries the operator's class path and arguments.

### What is out of scope?

- YAML Dags. They can already `$import` any Python provider, and the Python binding of a provider implemented in a
  Lang SDK works with the same `$import`.
- Re-implementing Python providers in TypeScript, Go or Java. Generated bindings cover using them from those languages.

## What defines this AIP as "done"?

- TypeScript, Go and Java Dags can use Python providers through generated bindings, and prek keeps the bindings in
  sync with each provider.
- Each SDK has a provider runner, and at least one provider implemented in each SDK is released and used from a
  Python Dag.
- The Provider Registry lists providers implemented in a Lang SDK and shows the bindings of Python providers.
- The release process for bindings and native packages is decided and documented.

## References

- [#79053](https://github.com/apache/airflow/pull/79053): ADRs for providers and hooks across Lang SDKs.
- [Core ADR-0025: Python provider operators in Lang SDK Dags](https://github.com/jason810496/airflow/blob/feature/lang-sdk/providers-adr/airflow-core/adr/lang-sdk/0025-python-provider-operators-in-lang-sdk-dags.md)
- [Core ADR-0026: Providers and hooks across Lang SDKs](https://github.com/jason810496/airflow/blob/feature/lang-sdk/providers-adr/airflow-core/adr/lang-sdk/0026-providers-and-hooks-across-lang-sdks.md): includes the Provider Registry data model and the steps to get there.
- [TypeScript ADR-0011](https://github.com/jason810496/airflow/blob/feature/lang-sdk/providers-adr/ts-sdk/adr/0011-providers-and-hooks-interface.md), [Go ADR-0017](https://github.com/jason810496/airflow/blob/feature/lang-sdk/providers-adr/go-sdk/adr/0017-providers-and-hooks-interface.md) and [Java ADR-0011](https://github.com/jason810496/airflow/blob/feature/lang-sdk/providers-adr/java-sdk/adr/0011-providers-and-hooks-interface.md): each SDK's authoring API.
- [Core ADR-0007: TaskFlow across the language boundary](https://github.com/apache/airflow/blob/main/airflow-core/adr/lang-sdk/0007-taskflow-across-language-boundary.md) and [Core ADR-0009: Provider operators as a generated DSL](https://github.com/apache/airflow/blob/main/airflow-core/adr/lang-sdk/0009-provider-operators-as-generated-dsl.md)
