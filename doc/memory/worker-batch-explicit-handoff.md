# Explicit workflow IDs during system Worker replacement

[Job 162447676148](https://github.com/auenkr/temporal-rs/actions/runs/52508412346/job/162447676148)
passed Go → Rust and Rust → Go at `ae518e42c4c28c8ca96dfec50d62be612e3f9273`.
[Artifact 18139413060](https://github.com/auenkr/temporal-rs/actions/runs/52508412346/artifacts/18139413060)
is temporal-worker-batch-explicit-handoff with seven-day retention.
Use the manual explicit_handoff option or pick `bf649e0c` on `f413c79a2`.
Skip the temporary trigger and removal. For retained replay enable
CANARY_BATCH_EXPLICIT_SWAP with the aligned, swap, chain, query and cap
flags. Leave restart disabled.

The SDK used visibility to preflight all 13 runs and the exact 11 targets
and to sample progress. StartBatchOperation supplied those 11 workflow/run
pairs through TargetExecutions with an empty query. Describe returned
the same ordered pairs. Both Workers treat explicit targets as a single
page. Go recordCompletedPages in go/service/worker/batcher/activities.go
and Rust Pages::record in rust/crates/temporal-worker/src/batcher/pages.rs
advance saved counts only after page completion. An unfinished explicit
page cannot produce the query fixture's two saved successes.

In each disposable namespace the evaluation-only Go Frontend overlay
forwarded three requests and held the fourth before History. After
SIGKILL and reaping, the attempt-one heartbeat still had page zero,
zero saved successes, no errors, an empty cursor and an estimate of 11.
Three cancellations were visible. The SDK read all 13 histories before
admitting the successor. Only target-1 through target-3 had cancellation
requests. The held call aborted without forwarding.

Attempt two ran on the opposite Worker and forwarded the entire 11-pair
set. All 14 forwarded calls matched the expected UUIDv5 using the nil
namespace and job ID, cancel action, workflow ID and run ID joined with
colons. All three repeated targets reused their original request IDs.
Each target history had exactly one cancellation request and ended
canceled. Both exclusions stayed open until signaled and completed
without cancellation. Both jobs reported 11 successes and zero errors.
Stopped SQL verified 14 executions, current rows, histories and visibility
rows per arm, with 11 canceled and three completed including the job.

This shows duplicate-free effects despite repeated calls. It does not
distinguish request-ID deduplication from handling already closed runs.
The [2/3 query failures](worker-batch-cancel-handoff.md) remain. Both
the selection mode and saved progress differ, so this comparison cannot
isolate selection mode alone. No production code changed.
