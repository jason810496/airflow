Subject: [DISCUSS] Community ownership of Lang SDK work after Airflow 3.5.0

Hi all,

I'd like to propose how the language SDKs (TypeScript, Go and Java) keep up with Airflow core after 3.5.0, and hear what you think:

1. An AIP that ships after 3.5.0 and changes the Dag authoring interface also covers the Lang SDKs. Its authors design what the new primitives mean for users of each SDK and how they work there, and implement them in the Lang SDKs. AIPs that don't change the authoring interface are not affected.
2. The Lang SDK code owners close the remaining feature gaps between the Python SDK and every Lang SDK by the 3.5.0 release.
3. The Lang SDKs get rotational releases, like providers: release managers take turns and release the SDKs on a regular cadence.

After that, the Lang SDKs never have to catch up with core again. A new authoring feature ships in Python and in every Lang SDK in the same release.

For example, under point 1 an AIP like AIP-105 (retry policies) would design and ship the retry policy API for TypeScript, Go and Java as part of the AIP itself.

## Why

It moves Airflow toward a workflow engine where the Dag author's language doesn't decide which features they get. It also keeps the Lang SDK project sustainable, since its progress no longer depends on a few people porting every core feature after each release.

This also needs to be in place before we add more language SDKs, such as a Rust SDK. Otherwise every new SDK brings its own round of catch-up work, and the review and implementation load on maintainers grows with each language.

## How much work this adds to an AIP

From my perspective, this shouldn't add much extra work for AIP authors.

AIP-72 [1] put task execution behind the Task Execution API, so a task in any language talks to Airflow over HTTP. AIP-108 [2] added the coordinator layer, which runs a task written in another language. The recent Python sidecar [3] runs the Python code a Lang SDK task needs, such as a custom XCom backend, a retry policy or a listener, in a Python process next to the SDK runtime, so the SDK reuses the Python implementation instead of porting it.

With these in place, adding a primitive to a Lang SDK is client-side work in the SDK: the authoring API, its serialization and the runtime behavior. The server-side changes are already part of the AIP's core work. Coding agents handle most of the per-language code well today, and the Lang SDK code owners will guide the interface design for each SDK.

Thoughts and concerns are welcome. Once the discussion settles, I'll follow up with a [LAZY CONSENSUS] thread.

[1] https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/311626182/AIP-72+Task+Execution+Interface+aka+Task+SDK
[2] https://cwiki.apache.org/confluence/x/pY4mGQ
[3] https://github.com/apache/airflow/pull/77868

Best,
Jason
