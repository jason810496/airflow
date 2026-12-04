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

# ADR-0021: Retry Policies Across Lang SDKs

## Status

Proposed.

## Context

A Python task's [`retry_policy`][retrypolicy] looks at the exception when the task fails and
returns a decision: retry, fail, reschedule, or apply the standard retry logic. The Python task
runner evaluates it in [`_handle_current_task_failed`][handle-failed], which is the only place a
policy runs.

A Lang SDK task never reaches that code. The supervisor hands the task to the coordinator for its
queue, and the runtime builds the final `RetryTask` or `TaskState` from `ti_context.should_retry`
alone. So:

- A Python Dag with stub TaskHandlers can set `retry_policy` on a stub task, but nothing evaluates
  it. The serializer writes only `has_retry_policy`, which the server uses for nothing but
  [Dag version diffs][version-diff].
- A Lang SDK Dag has no way to declare a policy.
- A policy written against Python exceptions has nothing to match a TypeScript, Go or Java error
  against. A model-backed policy such as the Common AI provider's [`LLMRetryPolicy`][llm-prompt]
  needs only the error text, so it can work once the error reaches Python.
- The TypeScript and Go runtimes put the error message in `retry_reason`
  ([TypeScript][ts-failure], [Go][go-failure]), which the REST API returns as the policy's reason.
  Java and Python leave it empty when no policy decides.
- No SDK has a public error that fails the task without retrying, as Python's
  `AirflowFailException` does.

This ADR fixes the contract every SDK shares. Each SDK records its own spelling in its own ADR:
[TypeScript](../../../ts-sdk/adr/0007-retry-policy-authoring-interface.md),
[Go](../../../go-sdk/adr/0012-retry-policy-authoring-interface.md) and
[Java](../../../java-sdk/adr/0006-retry-policy-authoring-interface.md). It builds on
[ADR-0019][adr-0019], still in review, for the `python` module of Python references.

## Decision

1. **A Lang SDK Dag's policy is an SDK policy or a Python reference.** An SDK policy is a function,
   or one of the SDK's built-in rule and chain policies, and runs in the runtime on the error the
   task threw. A Python reference is `retryPolicyRef(path, kwargs)` from ADR-0019's `python` module,
   and runs in the Python sidecar. `path` names a `RetryPolicy` subclass or a function
   returning a `RetryPolicy`, which the sidecar calls with `kwargs`, or a module-level `RetryPolicy`
   instance, which takes no `kwargs`. `kwargs` is plain JSON, so a policy whose arguments are
   Python objects, such as `ClassifierRetryPolicy`'s `categories`, is built by a factory function
   in the deployment's Python environment. The sidecar reads the connections and variables a
   policy asks for, such as `LLMRetryPolicy`'s `llm_conn_id`, as it does for the XCom backend.
   [ADR-0020][adr-0020] keeps a Lang SDK Dag's task callbacks to SDK functions, but retry policies
   keep Python references, since the Common AI provider's model-backed policies have no SDK
   equivalent.
2. **The decision has the same four actions as Python.** `retry` (optional delay), `fail`,
   `reschedule` (optional delay, with `max_reschedules`, `reschedule_timeout` or both) and
   `default`. The rules of [`RetryAction`][retryaction] apply unchanged: `retry` cannot extend
   `retries`, and a `reschedule` past its bound falls back to the standard retry logic with Python's
   reason, `Reschedule limit reached (max_reschedules=<n>)` or `Reschedule limit reached
   (reschedule_timeout=<timeout>)`, and the decision's own reason after a colon. Like Python, the
   runtime checks `max_reschedules` first and names only the first bound reached. It spells the
   timeout as Python's `str(timedelta)` does: `H:MM:SS`, with a `1 day,` or `<n> days,` prefix and a
   `.ffffff` suffix when they apply, such as `1:00:00` or `2 days, 0:30:00`. Each SDK's builders
   reject at build time what Python's constructors reject, such as a `reschedule` with no bound or a
   chain with no policies, and also a negative delay. A valid decision has one of the four actions,
   a finite delay of at least 0 only on `retry` or `reschedule`, and `max_reschedules` and
   `reschedule_timeout` only on `reschedule`. Any action may carry a reason, as Python's
   `RetryDecision` allows, so a `default` reply from the supervisor can say why. The SDK builders
   offer a reason only on `retry`, `fail` and `reschedule`, as Python's builders do. The runtime
   turns a `RetryDecisionResult` into its own decision without the builders, so a `default` keeps
   its reason, and a chain's trail shows it, such as `LLMRetryPolicy: retry policy timed out`, where
   Python shows `no decision` for a `default` without one.
3. **A policy can be set on a task or on the Dag.** A Dag-level policy applies to every task that
   sets none, as `default_args["retry_policy"]` does in Python. The SDK writes `has_retry_policy`
   on each task that ends up with a policy, and adds no other serialized field. Each SDK adds the
   policy field to its authoring specs by hand and leaves the generated `has_retry_policy` out of
   them, so an author cannot set the flag.
4. **Rule and chain policies match Python's.** A rule pairs a matcher with a decision, rules are
   tried in order, and the first match wins. A matched rule with no reason gives
   `Matched rule for <type>`, where `<type>` is the thrown error's type, the first entry of its
   `error_types` (decision 7), as Python names the exception's type. A chain asks its policies in
   order and the first decision other than `default` wins. A policy that throws counts as
   `default`. The winning reason names the policy that decided and what the earlier ones said, in
   [`ChainRetryPolicy`][chainretrypolicy]'s format. In that reason every SDK names a policy the
   same way: a rule policy is `RetryRules`, a nested chain is `RetryChain`, a function is
   `RetryPolicyFunc`, and a Python reference is the last segment of its path, such as
   `LLMRetryPolicy`. A chain can mix SDK policies and Python references in any order, and
   each Python reference costs one round trip to the sidecar.
5. **Every SDK gets a fail-fast error.** A task that throws it fails without consulting the policy
   and without using its remaining retries, as `AirflowFailException` does in Python.
6. **The runtime evaluates the policy and builds the final message.** The runtime asks the policy
   for any error thrown by the task's code or operator, or while resolving its arguments, and for
   a Go panic the runtime recovers from them. It does not ask for a missing task, which keeps its
   `removed` state, or for a task loop gate's failure, which keeps
   [ADR-0017](0017-task-loops-across-lang-sdks.md)'s no-retry rule. It then applies the decision
   as Python's `_handle_current_task_failed` does, shown in the Flows section:
   - `retry` sends `RetryTask` with the delay when `ti_context.should_retry` is set, and otherwise
     `TaskState(failed)`, both carrying the reason.
   - `reschedule` checks `max_reschedules` against `ti_context.task_reschedule_count` and
     `reschedule_timeout` against the try's first reschedule date, as Python's
     [`get_first_reschedule_date`][first-reschedule] does. That date is
     `ti_context.first_task_reschedule_start_date`, or, from a server that does not send it, the
     reply to `GetTaskRescheduleStartDate` for try `max_tries - retries + 1`. Neither is needed
     before the first reschedule. The runtime then sends `RescheduleTask` at now plus the delay,
     or plus the task's `retry_delay` when the decision has none.
   - `fail` sends `TaskState(failed)` with the reason.
   - `default` applies the standard logic. When the decision carries a reason, such as the
     sidecar's `retry policy timed out`, the runtime logs it without sending it.

   For a task's `retries` and `retry_delay`, the runtime uses the task's own values as its Dag
   serializes them. When the task has none, it uses
   `[core] default_task_retries` and `[core] default_task_retry_delay`, which the coordinator puts
   in the runtime's environment as `AIRFLOW__CORE__DEFAULT_TASK_RETRIES` and
   `AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY` in seconds, as it passes
   `AIRFLOW__OPERATORS__DEFAULT_DEFERRABLE` today.

   Only a policy's decision or a reschedule bound sets `retry_reason`. The runtime never copies the
   task's error or a panic value into it, on any failure path. The TypeScript and Go runtimes do so
   today and stop, and the error stays in the task log.

   Everything the runtime does after the task code returns, the policy call and every request to
   the supervisor included, such as `EvaluateRetryPolicy`, `GetTaskRescheduleStartDate` and the
   final state message, runs under a context that the task's SIGTERM does not cancel. So a Go
   task cancelled at `execution_timeout` can still evaluate its policy until SIGKILL. Go's
   `RetryContext` carries that context. When `GetTaskRescheduleStartDate` fails, the runtime logs
   it and applies `default`, as decision 10 does for other evaluation errors, where Python's
   runtime would raise. A reply with no start date means no timeout bound is reached, so the task
   reschedules, as in Python.
7. **A Python reference sees the error as `LangSdkTaskError`.** The runtime sends the error's
   `language`, `error_types`, `message` and `stack`. The sidecar builds one
   `airflow.sdk.exceptions.LangSdkTaskError` from them, with `str(exc)` set to
   `"<error_types[0]>: <message>"` and the stack added as a note with `add_note()`, so
   `traceback.format_exception` prints it. A custom Python policy can read `language` and
   `error_types`. `error_types` lists the error's type first and then what the language's own
   matching would also accept:
   - TypeScript: the prototype chain, by `constructor.name`, such as
     `["RateLimitError", "HttpError", "Error"]`. A class with an empty name is skipped.
   - Java: the superclass chain, by fully qualified name, such as
     `["java.net.SocketTimeoutException", "java.io.InterruptedIOException", "java.io.IOException",
     "java.lang.Exception", "java.lang.Throwable"]`. Interfaces are left out.
   - Go: the type of each error that `errors.As` walks, in its depth-first order through
     `Unwrap` and every branch of a joined error, as the package path and type name, such as
     `["*net/url.Error", "*net.OpError"]`.
8. **A Python reference gets the context of its task instance and Dag run.** The sidecar has no
   Python task to render a template context from. It builds `ti`, `dag_run`, `run_id`,
   `logical_date`, `ds`, `ts` and their variants, `data_interval_start`, `data_interval_end`, `var`
   and `conn` from the task instance and Dag run. The context has no `task`, `dag` or `params`.
   Every policy gets the task instance's `try_number`, which starts at 1, and
   `ti_context.max_tries`, as in Python's `_evaluate_retry_policy`. The runtime puts them in each
   SDK's `RetryContext`. For a Python reference, the supervisor sends the sidecar a
   `SidecarEvaluateRetryPolicy` (Schemas) with the task instance, its Dag run and
   `ti_context.max_tries`, and the sidecar reads `try_number` from the task instance. The task
   instance and Dag run go as they are, as they sit unmasked in a Python policy's context.
9. **A stub TaskHandler gets no retry policy for now.** A stub task's `retry_policy` keeps today's
   behavior: nothing evaluates it, and `retries` and `retry_delay` apply. The SDKs give a
   TaskHandler no way to declare a policy either. The Dag processor adds a Dag warning of a new
   `DagWarningType`, `unsupported stub option`, for a stub task whose serialized task has
   `has_retry_policy`, and the Language SDKs docs state the limitation. The Rejected alternatives
   section says why.
10. **Evaluation errors fall back to `default`.** A policy that throws, a sidecar that is not
    running, fails, or passes its deadline (decision 12), and a supervisor that does not know
    `EvaluateRetryPolicy` all give `default`, with the cause in the task log. The runtime also
    checks every decision a policy returns against decision 2's rules, since a TypeScript object or
    a Go struct can be built without the builders. A value that fails the check, or is not a
    decision, gives `default` and is logged, and a chain records it as `invalid decision`, as
    `ChainRetryPolicy` does for a value that is not a `RetryDecision`, and records a policy that
    throws as `<name>: raised <type>`, where `<type>` is the first `error_types` entry the runtime
    computes for what it threw (decision 7). A Python reference whose `default` reply has a reason
    is recorded as `<name>: <reason>`, and one whose request fails, such as on an older supervisor,
    as `<name>: retry policy request failed`. The sidecar drops a delay from a `fail` or `default`
    before it replies, since a Python `RetryRule` may carry one there and Python ignores it, and
    raises a negative delay to 0, which is when Python would run the retry. So a valid Python
    decision always passes the check. This is what Python's [`_evaluate_retry_policy`][evaluate]
    does when a policy raises. Failing the task instead would let an outage of a policy's own
    dependency, such as a model endpoint, use up a task's retries.
11. **The supervisor masks secrets in both directions.** It holds every secret the task used: it
    masks connection and variable values when it serves them, and registers every `MaskSecret` the
    runtime sends. The sidecar knows only what it fetched itself. So the supervisor masks the
    error's `message` and `stack` before it sends `SidecarEvaluateRetryPolicy`, and the decision's
    `reason` before it returns `RetryDecisionResult`, as it masks a loop gate's reason today. It
    also masks the `retry_reason` of the runtime's `TaskState` and `RetryTask`, since an SDK
    policy's reason never passes the sidecar, and then cuts it to its first 500 Unicode code
    points, as Python does. A secret does not reach a model even when the policy sets
    `redact_exception=False`, and the policy's own masking still runs in the sidecar.
12. **Evaluation has its own timeout.** The sidecar runs each `SidecarEvaluateRetryPolicy` under a
    new `[sdk] retry_policy_timeout`, 60 seconds by default, separate from ADR-0020's
    `[sdk] sidecar_hook_timeout` for listener hooks. A policy call is network bound and can make
    several model calls, such as a `ClassifierRetryPolicy` that falls back to an `LLMRetryPolicy`.
    When the policy passes that timeout, the sidecar logs it and replies `default` with the reason
    `retry policy timed out`, which the runtime logs, and the sidecar keeps running. It bounds the
    call as it bounds ADR-0020's hooks under `sidecar_hook_timeout`. A call it cannot interrupt,
    such as one blocked in native code, is the stuck case below. For this call
    the supervisor's per-call timeout of ADR-0019 becomes `retry_policy_timeout` plus a few
    seconds, as ADR-0020 lengthens it for a call that carries hooks, so the sidecar's own timeout
    always fires first. The supervisor restarts the sidecar only when that longer timeout passes,
    since the sidecar is then stuck, and replies `default` itself with the same reason. ADR-0019's
    rule that a sidecar timeout fails the task does not apply to this call. The restarted sidecar
    builds the policy again on its next request.

    The supervisor also replies `default`, with the reason
    `retry policy cut short by execution_timeout`, when the next signal it will send the task is
    the same few seconds away, if that comes first. Before SIGTERM, that signal is SIGTERM, sent
    `[core] killed_task_cleanup_time` after `execution_timeout`. After SIGTERM, it is SIGKILL, so
    the supervisor records the SIGKILL time when it sends SIGTERM for `execution_timeout`. It
    replies once the next signal is a few seconds away, even for a request already in flight.
    The supervisor answers `EvaluateRetryPolicy` asynchronously, as ADR-0019 answers sidecar
    calls, so its loop keeps running while the sidecar works. It tracks the pending request, and
    its main loop and the wait between SIGTERM and SIGKILL in `kill()` both wake at that time and
    send the reply, since today they sleep until the signal itself.
    Other kills, such as one the server asks for, do not use this cap. The supervisor does not
    restart the sidecar then, and drops the sidecar's late reply. It answers any later
    `EvaluateRetryPolicy` of the same try, such as the next reference of a chain, the same way at
    once. Without this cap, a kill during evaluation would end the task with the state inferred
    from its exit code, and no reason. The runtime has no timeout of its own for this request,
    since the supervisor always replies.
13. **Each SDK exports its retry API from its root.** A Dag author imports the policy and decision
    types, the rule and chain builders, and the fail-fast error from the SDK's main module, as for
    every other authoring type. The SDK keeps their code in an internal `retry` module and
    re-exports them, so authors get no new namespace. Python references stay in ADR-0019's
    `python` module.

## Schemas

The supervisor schema adds these models in its next dated version, and each SDK regenerates them,
except `SidecarEvaluateRetryPolicy`. The supervisor sends that one to ADR-0019's per-task Python
sidecar, the helper process that runs the XCom backend today (`coordinators/_xcom_backend.py`),
whose models are Python only, so no SDK sees it. The helper's message unions and run loop gain the
request, and the supervisor starts the helper on the first `EvaluateRetryPolicy` when the XCom
backend has not, as ADR-0019 starts it for asset URIs.

```python
class LangSdkError(BaseModel):
    language: Literal["typescript", "go", "java"]
    # most specific first, at least one entry, no empty names
    error_types: list[Annotated[str, Field(min_length=1)]] = Field(min_length=1)
    message: str
    stack: str | None = None


class PythonRetryPolicyRef(BaseModel):
    path: str
    kwargs: dict[str, JsonValue] = {}


class EvaluateRetryPolicy(BaseModel):  # runtime to supervisor; the reply is RetryDecisionResult
    error: LangSdkError
    ref: PythonRetryPolicyRef
    type: Literal["EvaluateRetryPolicy"] = "EvaluateRetryPolicy"


class SidecarEvaluateRetryPolicy(BaseModel):  # supervisor to sidecar; only error is masked
    error: LangSdkError
    ref: PythonRetryPolicyRef
    max_tries: int  # ti_context.max_tries
    ti: TaskInstance  # execution API models, for the context of decision 8
    dag_run: DagRun
    type: Literal["SidecarEvaluateRetryPolicy"] = "SidecarEvaluateRetryPolicy"


class RetryDecisionResult(BaseModel):
    action: RetryAction  # airflow.sdk.definitions.retry_policy.RetryAction
    retry_delay_seconds: float | None = None
    reason: str | None = None
    max_reschedules: int | None = None
    reschedule_timeout_seconds: float | None = None
    type: Literal["RetryDecisionResult"] = "RetryDecisionResult"
```

The task SDK adds:

```python
# airflow.sdk.exceptions
class LangSdkTaskError(Exception):  # not AirflowException, so AirflowException rules skip it
    language: str
    error_types: list[str]
```

## Flows

How a runtime handles a failed task:

```mermaid
flowchart TD
    A[Task code throws] --> B{SDK fail-fast error?}
    B -- yes --> F0[TaskState failed]
    B -- no --> C{Policy?}
    C -- none --> STD
    C -- SDK policy --> N[Evaluate in the runtime on the thrown error]
    C -- Python reference --> P[EvaluateRetryPolicy to the supervisor, which asks the sidecar]
    N -- throws --> STD
    P -- error or timeout --> STD
    N --> D{action}
    P --> D
    D -- fail --> F1[TaskState failed, retry_reason]
    D -- retry --> R{should_retry?}
    R -- yes --> RT[RetryTask, retry_delay_seconds, retry_reason]
    R -- no --> F1
    D -- reschedule --> RS{Within max_reschedules and reschedule_timeout?}
    RS -- yes --> RST[RescheduleTask at now + delay]
    RS -- no --> STD2[Standard logic, retry_reason names the bound]
    RS -- start date lookup fails --> STD
    D -- default --> STD
    STD[Standard logic] --> R2{should_retry?}
    R2 -- yes --> RT2[RetryTask]
    R2 -- no --> F2[TaskState failed]
```

A task whose policy chains an SDK rule policy and `LLMRetryPolicy`:

```mermaid
sequenceDiagram
    participant RT as Runtime
    participant SV as Supervisor
    participant HP as Python sidecar
    RT->>RT: task throws UpstreamError
    RT->>RT: RetryRules: no rule matches, default
    RT->>SV: EvaluateRetryPolicy(error, ref=LLMRetryPolicy, kwargs)
    SV->>HP: SidecarEvaluateRetryPolicy(masked error, ref, max_tries, ti, dag_run)
    HP->>HP: build the policy once per run, evaluate on LangSdkTaskError
    HP-->>SV: RetryDecisionResult(fail, "schema mismatch, not transient")
    SV-->>RT: RetryDecisionResult, with the reason masked
    RT->>SV: TaskState(failed, retry_reason="LLMRetryPolicy: schema mismatch, not transient (after RetryRules: no decision)")
```

## Rejected alternatives

**Evaluate a stub task's Python `retry_policy` in the sidecar.** On a stub task's failure the
runtime would send the error to the sidecar, which would load the Python Dag, find the stub task
and call its `retry_policy` on a `LangSdkTaskError`. It is rejected for now:

- `ExceptionRetryPolicy` rules name Python exception classes, so a stub task's rules would need a
  new way to match a foreign error by its type name. Type names are not unique across TypeScript
  packages, and a Go sentinel error such as `context.DeadlineExceeded` has no type of its own.
- The sidecar would load the Python Dag on every stub task run, a load ADR-0020 also leaves out for
  stub task callbacks.
- The policy would be written in Python while the code it judges is in another language, by
  another author, so a rule can drift from the errors the handler throws.

A later ADR can add it, together with stub task callbacks, once a stub task run loads its Python
Dag.

## Consequences

- The core changes are:
  - `EvaluateRetryPolicy`, `RetryDecisionResult` and their parts in the supervisor schema, which
    each SDK regenerates;
  - `SidecarEvaluateRetryPolicy` beside the XCom backend's sidecar models, which the supervisor
    sends the sidecar;
  - the supervisor starts the XCom helper process on the first `EvaluateRetryPolicy` when the XCom
    backend has not, and the helper's message unions and run loop handle
    `SidecarEvaluateRetryPolicy`;
  - the sidecar builds and caches Python references for the run and evaluates them;
  - the supervisor masks the request and the reply, masks and cuts the `retry_reason` of the
    runtime's `TaskState` and `RetryTask`, and applies decision 12's longer per-call timeout and
    `execution_timeout` cap;
  - each coordinator passes `[core] default_task_retries` and `[core] default_task_retry_delay`
    to its runtime;
  - the `[sdk] retry_policy_timeout` setting;
  - `LangSdkTaskError` in the task SDK;
  - `has_retry_policy` in the core serialization schema, so the SDK schemas generated from it carry
    the flag. The schema gets no default, so Python keeps writing `false` on every task.
    `scripts/ci/lang_sdk_serialization/compare.py` drops it from `TASK_KEYS_NOT_COMPARED` and adds
    `has_retry_policy: false` to the defaults `compare_fields` accepts for a missing key, since the
    SDKs write it only on a task with a policy. `test_dags.yaml` gains a task with a `retry_policy`
    key, under a new `retry_policy` feature that `FEATURES`, the `test_dags.yaml` header and
    `KEY_FEATURES` in `test_compare.py` list, and `serialize_python.py` builds it with a policy.
    The core PR appends `-retry_policy` to the `--supports` strings of `check_go_sdk.py` and
    `check_java_sdk.py` and to the Go check's test. It regenerates the SDK fixtures as usual, where
    the new task has no flag until its SDK supports it. Each SDK's PR then enables the feature and
    regenerates its fixture: Go and Java drop the exclusion, and TypeScript adds `retry_policy` to
    `SUPPORTED_FEATURES`;
  - the `unsupported stub option` Dag warning, and a note in the Language SDKs docs' stub task
    section, which today says a stub task supports every task-level feature;
  - a note in the Language SDKs docs on the `fallback_rules` limitation below.
- A TypeScript or Go task's `retry_reason` in the REST API is empty unless a policy decision or a
  reschedule bound set it, as for Python and Java tasks. The task's error is in the task log.
- `LLMRetryPolicy` and `ClassifierRetryPolicy` work unchanged on a `LangSdkTaskError`, except
  their `fallback_rules`: only a `RetryRule` that names `LangSdkTaskError`, or `Exception` or
  `BaseException` with the default `match_subclasses=True`, matches a Lang SDK error, and it
  matches every one. A floor that
  tells errors apart for a model outage is an SDK rule policy later in the chain. With
  `include_traceback=True` the model sees the runtime's stack, since it is a note on the exception.
- A Lang SDK task that fails uses the sidecar only when its policy has a Python reference.
- `retry_policy_timeout` must be longer than a policy's own `timeout` times the model calls it can
  make, or the policy always gives `default`. The Language SDKs docs say so.
- No runtime stops a task at `execution_timeout` itself; the supervisor's SIGTERM does. A Go task
  cancelled by SIGTERM fails through the normal path, so its policy runs, with SIGKILL as the
  deadline. A TypeScript or Java task is killed and gets the state inferred from its exit code, as
  today, so its policy does not see an `execution_timeout`.
- Each SDK's `capabilities.yaml` adds a `retry-policy` capability, which goes into the compat
  matrix script and the Language SDKs docs.
- An older supervisor rejects `EvaluateRetryPolicy`, so a Python reference falls back to `default`
  there, and SDK policies still work.
- `RetryDecisionResult.action` reuses Python's `RetryAction`, so the schema and each SDK's generated
  enum follow it when Python adds an action.

[retrypolicy]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/definitions/retry_policy.py#L151
[retryaction]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/definitions/retry_policy.py#L52
[chainretrypolicy]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/definitions/retry_policy.py#L433
[handle-failed]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L2052
[first-reschedule]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L786
[evaluate]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L1974
[version-diff]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/airflow-core/src/airflow/serialization/dag_version_diff.py#L231
[llm-prompt]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/providers/common/ai/src/airflow/providers/common/ai/policies/retry.py#L336
[ts-failure]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/ts-sdk/src/coordinator/runtime.ts#L542
[go-failure]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/go-sdk/pkg/execution/task_runner.go#L162
[adr-0019]: https://github.com/apache/airflow/pull/77582
[adr-0020]: https://github.com/apache/airflow/pull/77771
