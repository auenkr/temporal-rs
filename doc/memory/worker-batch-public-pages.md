# Both system Workers continued a visibility-selected cancellation

[Actions run 52481579821, job 162357200654](https://github.com/auenkr/temporal-rs/actions/runs/52481579821/job/162357200654)
passed at `3a33775c59e6936f895c61dbcf312b3598a417d1`.
[Artifact 18128795583](https://github.com/auenkr/temporal-rs/actions/runs/52481579821/artifacts/18128795583)
is `temporal-worker-batch-pages`. On `dd5727aa5` take `4840830ea` and
these notes. Skip the temporary trigger and cleanup `00edd1a5e`.
The restored tree matches `4840830ea`. Select `capped_query=true` in
Public workflow batch cancellation. The explicit and previous query
modes remain available.

Pinned Go uses a fixed Worker request size of 1000 in
`go/service/worker/batcher/activities.go`. Rust also defaults to 1000.
Neither Worker was patched or given a page-size override. The launcher
wrote `frontend.visibilityMaxPageSize` set to 2 with a single namespace
constraint for each disposable arm. The pinned Go Frontend applies this
supported setting in ListWorkflowExecutions. Its test-only observer
captures the original request size before the handler mutates it and
the effective persistence size after the cap. It leaves responses intact.

Both preflights listed all five running workflow/run pairs in pages of
2, 2 and 1. The exact cancellation query returned only the three intended
pairs in pages of 2 and 1. These SDK reads requested two rows directly.
The Worker reads were identified separately by their adjusted query.

| Worker | Namespace suffix after evals-canary- | Requested | Effective | Returned |
|---|---|---:|---:|---|
| Go, host ip-10-0-140-104 | bb287680-4cfb-4a6c-8b0a-3f6b1a557e69 | 1000 | 2 | 2 then 1 |
| Rust, PID 22507 | bf5c162d-1345-4d12-a11b-78dc43c220b2 | 1000 | 2 | 2 then 1 |

Each first request started with an empty cursor. Its nonempty response
cursor exactly matched the next request. The second response ended the
chain. The union contained exactly the three intended pairs. Both
checkers rejected a removed continuation and six other mutations.
For replay set CANARY_BATCH_QUERY and CANARY_BATCH_CAP to true. Retain
visibility-cap.yaml and the Frontend logs with batch-page and batch-cap
records alongside the public API evidence.

Each namespace Worker completed the job with three successes and no
errors. Each target recorded one cancellation request from the expected
requester with the expected cause, then reached Canceled. Both exclusions
remained running until separately signaled. Final SQL verified six
executions, current pointers, full histories and visibility records per
arm, with three canceled and three completed. The test exercises one
continuation per Worker. It does not measure 1000-row pages, recovery
after a failed page, or replay under concurrent writes.
