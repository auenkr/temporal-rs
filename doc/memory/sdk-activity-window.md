# Concurrent activities in one paginated SDK workflow

The [pinned Cadence case](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/concurrentExec.go)
schedules 25 activities initially and replenishes one slot after each
completion up to 250 total. This fills the gap between the existing
multi-workflow soak and the separate long-history pagination probe.
The [manual workflow](../../.github/workflows/temporal-sdk-window.yml)
runs the same Go SDK application on homogeneous Go and Rust stacks,
each with a new PostgreSQL database pair and namespace.

The [SDK workflow](../../evals/cmd/sdk-canary/window.go) uses a selector
and one distinct activity ID per input. Eager dispatch is disabled.
The worker blocks the first 25 callbacks until all have entered, then
permits one completion per 100 ms tick to encourage a long history.
It rejects repeated indices, retries and mismatched IDs. Each callback
returns its index plus one. The client must receive 1 through 250 in
index order, independent of completion order.

The [checker](../../evals/scripts/check-sdk-window.py) requires more
than 1,000 contiguous events, a maximum of 25 outstanding schedules,
one linked start and completion per index and no unhandled event types.
It checks every activity input and output and the decoded workflow
result. At requested page sizes 31 and 127, each request must use the
preceding token and the correct namespace and execution. Both complete
traversals must exactly match the SDK iterator history. The Go SDK
replays that history. The stopped SQL reader compares all event batches,
branch, execution, current pointer and closed visibility. Controls
corrupt a completion link, each traversal's second request token and
the current pointer.

Workflow task grouping may vary. The comparison requires identical
ordered results and validates each stack against its own recorded
history. This is a correctness probe with paced activity completion.
It does not measure throughput, mixed-service handoffs or retry behavior.

[Actions 52530420321, job 162522130257](https://github.com/auenkr/temporal-rs/actions/runs/52530420321/job/162522130257)
passed at `5e8434654` on 2026-12-29 with [artifact 18148569371](https://github.com/auenkr/temporal-rs/actions/runs/52530420321/artifacts/18148569371).
Both arms overlapped the first 25 callbacks, returned the same ordered
250 results and passed SDK replay, SQL validation and four negative
controls each. The final workflow has manual dispatch only.

| Stack | Run | Events | Pages at 31 | Pages at 127 |
|---|---|---:|---:|---:|
| Go | `01a2c200-7758-77b7-abd3-48542051b419` | 1505 | 25 | 6 |
| Rust | `fd5ae36c-ea9e-49a6-b70d-4419f7cf837d` | 1505 | 25 | 6 |

Page sizes are request values. The server can return complete event
batches. The checker compares the entire concatenated history and
does not assume a fixed number of events per response.
