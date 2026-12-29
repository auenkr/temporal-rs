# Visibility-selected public workflow cancellation

[Actions run 52479929192, job 162351685201](https://github.com/auenkr/temporal-rs/actions/runs/52479929192/job/162351685201)
passed at `feaedc36e5a7619c4c65536c42bbe33fdf1fa3d9`.
[Artifact 18128585729](https://github.com/auenkr/temporal-rs/actions/runs/52479929192/artifacts/18128585729)
is `temporal-worker-batch-query`. On `c560c38fe` take `f6b970303`
and these notes. Skip the temporary trigger and removal `805c21a25`.
The restored manual-only tree matches `f6b970303`. Select
`visibility_query=true` for this case. Explicit selection remains the
default and was previously verified in run 52478162903.

## Before submission

Each disposable eval namespace supplied a unique prefix for every ID.
All five application workflows answered the waiting query. Public
ListWorkflowExecutions with page size two saw all five running workflow
and run ID pairs in pages of 2, 2 and 1. The exact submitted selector
combined WorkflowType BatchTarget with a WorkflowId prefix ending in
target-. It returned only target-1, target-2 and target-3 in pages of
2 and 1. The control and targetX-1 had the same workflow type. Neither
matched. Both listings had to match the original SDK run IDs before
StartBatchOperation. The request contained no explicit executions.

## Actual Worker pages and outcomes

Only the system Worker changed. A test-only Go Frontend build overlay
logged successful visibility list requests, original requested size,
input and output cursors and returned workflow/run pairs. It did not
modify the Worker or the returned pages. The report isolates the
Worker query by its appended Running or Paused predicate. Preflight
requests do not carry this predicate.

| Worker | Requested size | Rows per successful fetch | Continuation |
|---|---:|---|---|
| Go, host ip-10-0-136-188 | 1000 | 3 | None returned |
| Rust, PID 22674 | 2 | 2, 1 | First output matched second input |

Rust used TEMPORAL_WORKER_BATCH_PAGE_SIZE=2 with its dedicated batch
namespace. Both Workers fetched exactly the three expected pairs.
The checker rejected a removed Rust continuation in addition to six
mutations per arm. This run does not establish Go Worker continuation,
behavior under concurrent changes, or recovery after a page failure.

Both job histories confirmed the expected namespace Worker identity.
Describe and List showed completed cancellation. Each job reported
three successes and no errors. Each selected history contained one
request with requester batch-canceler and cause scoped cancellation,
then a terminal cancellation. Both controls stayed running until their
own finish signals and had no cancellation requests. Final SQL matched
six executions, current pointers, histories and visibility rows per
arm, with three canceled targets and three completed runs including
the job. For replay set CANARY_BATCH_QUERY=true and retain preflight.json,
the Frontend logs, run histories, API responses and hostname.txt.
