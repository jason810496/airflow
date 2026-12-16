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

### Candidate providers

A Lang SDK provider is worth adding only when that language's library gives users something the Python provider
cannot. Airflow does not port its Python providers. Candidates:

| SDK | Provider (library) | Why users care |
| --- | --- | --- |
| TypeScript | Playwright | Reuse existing browser test suites and page objects for scraping, synthetic checks or deploy gates |
| TypeScript | AI agents (Vercel AI SDK) | Schedule the agents and tools an app team already wrote in TypeScript, with no port to Python |
| Java | JDBC (vendor drivers) | Oracle, DB2 on z/OS, Teradata and SAP HANA with the vendor driver jar, and no Python-to-JVM bridge |
| Java | Kafka (kafka-clients, Schema Registry serdes) | Typed, schema-checked, exactly-once produce with built-in Avro and Protobuf serdes |
| Go | Helm (Helm SDK) | Install, upgrade, test and roll back releases in process, with no `helm` CLI in the image |

### Package Naming

A native package has no language segment. A binding names the language that implements the provider:

| Implemented in | Python | TypeScript | Go | Java |
| --- | --- | --- | --- | --- |
| Python (`amazon`) | `apache-airflow-providers-amazon` | `@apache-airflow/providers-python-amazon` | `github.com/apache/airflow/go-sdk/providers/python/amazon` | `org.apache.airflow:airflow-provider-python-amazon` |
| TypeScript (`playwright`) | `apache-airflow-providers-ts-playwright` | `@apache-airflow/providers-playwright` | `github.com/apache/airflow/go-sdk/providers/ts/playwright` | `org.apache.airflow:airflow-provider-ts-playwright` |

### Installation

Users install each half where it runs:

| Used from | Install |
| --- | --- |
| A Dag in the implementing language | A dependency of the Dag project. Workers need nothing more |
| A Dag in another language | The binding in the Dag project, plus the provider where its tasks run: pip for a Python provider, or the coordinator's providers path for a Lang SDK provider |

Hooks do not cross languages. A task in any language reads the same Airflow connection through a hook in its own
language. Connection types and their UI forms stay in Python, so a Lang SDK provider that adds a connection type
declares it in its Python binding.

## Provider Registry

The [Provider Registry](https://airflow.apache.org/registry/) lists Python providers only today. Its data model has
one PyPI package per provider, and each module has a Python import path. This AIP extends the model so that a
provider can be implemented in any language and used from every language. Lines marked `+` are new, and `~` is an
existing field with a new source:

```
  Provider                     one entry per provider, id "amazon" or "ts.playwright"
+   implementation_language    python | typescript | go | java
+   packages[]                 language, kind (native | binding), package name, index URL, version, install command
    Module                     id is the Python class path
      type                     operator | hook | sensor | ...
+     languages                import statement per language where the module is usable
~     parameters               read from operator-spec.json, with types shown per language
```

The extraction pipeline reads two new inputs next to `provider.yaml`:

```
providers/*/provider.yaml           (Python providers and Python bindings) ┐
providers/**/operator-spec.json                                            ├─> extract ─> providers.json   + implementation_language, packages[]
generated bindings in each SDK                                             ┘              modules.json     + languages
                                                                                          versions/{id}/{version}/parameters.json
                                                                         ─> site: language filter, language tabs for install and imports
```

Every Lang SDK provider has a `provider.yaml` through its generated Python binding, so `provider.yaml` stays the
Registry's single source of providers.

The provider list gets a language filter, and each card shows the languages a provider can be used from:

![Provider list with a language filter](images/registry-providers-list.png)

A Python provider's page shows the TypeScript, Go and Java bindings, with install commands and imports per language:

![Amazon provider page with the TypeScript tab selected](images/registry-provider-amazon.png)

A Lang SDK provider's page shows the native package and the generated bindings:

![Playwright provider page with the Python tab selected](images/registry-provider-ts-playwright.png)

Steps to fill the gap:

1. Add `implementation_language`, `packages[]` and `Module.languages` to the Registry contract models.
2. Read `operator-spec.json` and the generated bindings in the extraction scripts to fill in per-language imports and
   parameters.
3. Match the release filter, which keeps only versions with a `providers-<id>/<version>` tag today, to the tags of
   bindings and native packages. This depends on the release cadence below.
4. Add the language filter and the language tabs to the site.
5. Show download counts where the package index has a stats API (PyPI and npm). Maven Central and Go modules show none.

## Open item: release cadence

Who releases the generated bindings and the native Lang SDK provider packages, and how they fit the
provider release waves:

- **Option A:** the provider release manager generates and publishes every binding and native package in
  the same provider wave.
- **Option B:** the provider release manager commits the specs only. A Lang SDK release manager releases bindings and
  native packages on their own cadence, such as every two or three provider waves, or when needed.

Either option also decides who maintains Lang SDK providers in the community. Option B amends decision 8 of ADR-0009.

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

- YAML Dags. They can already `$import` any Python provider, and a Lang SDK provider's Python binding works with the
  same `$import`.
- Porting Python providers to TypeScript, Go or Java.

## What defines this AIP as "done"?

- TypeScript, Go and Java Dags can use Python providers through generated bindings, and prek keeps the bindings in
  sync with each provider.
- Each SDK has a provider runner, and at least one Lang SDK provider per SDK is released and used from a Python Dag.
- The Provider Registry lists Lang SDK providers and shows the bindings of Python providers.
- The release process for bindings and native packages is decided and documented.

## References

- [#79053](https://github.com/apache/airflow/pull/79053): ADRs for providers and hooks across Lang SDKs.
- [Core ADR-0025: Python provider operators in Lang SDK Dags](https://github.com/jason810496/airflow/blob/feature/lang-sdk/providers-adr/airflow-core/adr/lang-sdk/0025-python-provider-operators-in-lang-sdk-dags.md)
- [Core ADR-0026: Providers and hooks across Lang SDKs](https://github.com/jason810496/airflow/blob/feature/lang-sdk/providers-adr/airflow-core/adr/lang-sdk/0026-providers-and-hooks-across-lang-sdks.md)
- [TypeScript ADR-0011](https://github.com/jason810496/airflow/blob/feature/lang-sdk/providers-adr/ts-sdk/adr/0011-providers-and-hooks-interface.md), [Go ADR-0017](https://github.com/jason810496/airflow/blob/feature/lang-sdk/providers-adr/go-sdk/adr/0017-providers-and-hooks-interface.md) and [Java ADR-0011](https://github.com/jason810496/airflow/blob/feature/lang-sdk/providers-adr/java-sdk/adr/0011-providers-and-hooks-interface.md): each SDK's authoring API.
- [Core ADR-0007: TaskFlow across the language boundary](https://github.com/apache/airflow/blob/main/airflow-core/adr/lang-sdk/0007-taskflow-across-language-boundary.md) and [Core ADR-0009: Provider operators as a generated DSL](https://github.com/apache/airflow/blob/main/airflow-core/adr/lang-sdk/0009-provider-operators-as-generated-dsl.md)
