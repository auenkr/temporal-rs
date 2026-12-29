# Explicit-run history requests with archive reads disabled

## Coverage gap

The pinned [Go helper tests](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/frontend/workflow_handler_test.go#L2417-L2454)
exercise historyArchived directly. The [raw history case](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/frontend/workflow_handler_test.go#L4584-L4604)
sets SkipArchival. The [Rust handler tests](../../rust/crates/temporal-frontend/src/workflow_handler/tests/histories.rs)
cover page limits and close-event conversion. The [SDK canary](../../evals/cmd/sdk-archive/main.go)
contrasts live and archived requests with archival configured. None of
these independently varies the mutable-state result and the live result
under disabled reads in both handlers.

## Isolated comparison

The [manual workflow](../../.github/workflows/disabled-archive-routing.yml)
appends test cases to the existing Go and Rust test modules only in
disposable runner checkouts. The [Go test](../../evals/archive-routing/handler.go.txt)
calls WorkflowHandler.GetWorkflowExecutionHistory. The [Rust test](../../rust/evals/archive-routing/handler.rs)
calls the WorkflowService implementation with ArchiveReads installed and
disabled. Both supply a valid explicit run ID, a first page of size 10
and mocked History dependencies. The matrix checks 24 rows per language.

| Axis | Values in log order |
| --- | --- |
| skip | false, true |
| probe | 0 success, 1 NotFound, 2 Unavailable, 3 DeadlineExceeded |
| live | 0 success, 1 NotFound, 2 Unavailable |

Probe values are potential responses only. An uncalled mock does not
establish that the corresponding error occurred. The workflow checks
every row exactly once and each test independently asserts its handler
response and calls. No service, network transport or database is involved.

[Go routing](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/frontend/workflow_handler.go#L1023-L1038)
computes historyArchived before testing the read flag. Its
[probe](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/frontend/workflow_handler.go#L7099-L7118)
returns a boolean. [Rust routing](../../rust/crates/temporal-frontend/src/workflow_handler/histories.rs#L70-L97)
tests the read flag before calling history_missing. The tested configuration
disables archival statically. Both handlers also use this decision point
when only the read flag is off, which was reviewed in source.

## Verified outcomes

[Actions 52538343239](https://github.com/auenkr/temporal-rs/actions/runs/52538343239)
at `a86161e48e0dfd5b7da2776c4db07a94e8cd09b3` passed both jobs.
Each row below aggregates 12 cases per language. Go uses exact mock
expectations and Rust checks the recorded requests.

| skip_archival | [Go mutable-state calls](https://github.com/auenkr/temporal-rs/actions/runs/52538343239/job/162549329817) | [Rust mutable-state calls](https://github.com/auenkr/temporal-rs/actions/runs/52538343239/job/162549330258) | Live calls per handler |
| --- | --- | --- | --- |
| false | 12 | 0 | 12 |
| true | 0 | 0 | 12 |

Both handlers returned the live result in all cases. Each had eight
successes with event ID 7, token `live-next` and archived=false, eight
live NotFound errors and eight live Unavailable errors. Even a Go probe
NotFound followed by a successful live reply yielded that live reply.
No public result mismatch was observed. Keep the Rust short circuit.

A mocked DeadlineExceeded reply does not expire the caller's context.
A slow Go probe could consume a real deadline or add load. This test
measures neither latency nor effects of cancellation, retries or transport
error mapping. The [enabled-read routing analysis](sdk-canary-archive-coverage.md)
is separate. On `d21eceffb` take `295b8f61f` and this note only. Skip
temporary triggers and restoration commits.
