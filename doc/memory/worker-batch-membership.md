# Exact-ID query undercounts a completed cancellation

[Job 162454251819](https://github.com/auenkr/temporal-rs/actions/runs/52510340791/job/162454251819)
failed the strict 11-success requirement in both directions at
`7ec1c1064260a16b06fd24b270baa607c7ca771c`.
[Artifact 18141365214](https://github.com/auenkr/temporal-rs/actions/runs/52510340791/artifacts/18141365214)
has seven-day retention. Pick `9b8a0963` on `ba732fbd` for the manual
membership option. Skip the temporary push trigger and its removal.

The public cancellation query used WorkflowId IN with exactly 11
namespace-prefixed IDs. SDK listings verified the same 11 workflow/run
pairs before submission, with the Worker stopped and after completion.
Go adjustQueryBatchTypeEnum and Rust batcher::activity::adjust_query
both add a running-or-paused predicate for cancellation. The adjusted
list contained 11, then eight, then zero. The checker separated SDK
two-row reads from Worker requests for 1000 capped to two by the Frontend.

Both first Workers saved target-10 and target-11 on page one. They also
fetched target-9 on page two and requested its cancellation. At the
attempt-one heartbeat and after SIGKILL, two successes were saved and
three cancellations were visible. Outage histories identified all three.
The test-only Frontend barrier held the fourth call, which aborted before
History. The omitted run was the only canceled member outside page one.

| Replacement | Omitted workflow ID | Run ID |
|---|---|---|
| Go → Rust | evals-canary-9c856c7f-5dd4-40e8-9eb3-7a42b5d74e84-target-9 | 01a2c191-f245-7b20-8ee2-fd7dffefad3d |
| Rust → Go | evals-canary-e054f2ab-3ca9-490c-bde2-61040ce86192-target-9 | 01a2c192-bcbc-7057-9c21-9377b90af665 |

Both attempt-two owners resumed at the exact saved cursor. Retry pages
contained 2+2+2+2+0 rows, exactly the eight still eligible pairs.
Forwarding records showed three calls before replacement and eight after,
with deterministic request IDs and zero repeated targets. The reported
10 equals two saved plus eight retried. Target-9 was absent from both
counts. All 11 histories had one request each and ended canceled. Both
exclusions completed without cancellation. SQL verified 14 executions,
current rows, histories and visibility rows per arm, with 11 canceled
and three completed. The job-result failure prevented subsequent mutation
checks. Preserve the original [2/3 failures](worker-batch-cancel-handoff.md).

This identifies the missing contribution for these two runs. An exact
ID list stabilizes the submitted query, but the Worker necessarily drops
closed runs from eligibility. The [explicit-ID control](worker-batch-explicit-handoff.md)
uses a different checkpoint. No production behavior changed.
