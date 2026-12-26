# Matching queries around a History restart

The `restart_history` window in 51943821058 on `16d877fc3` showed zero successful Matching query pairs with Go and one with Rust. The separate `query` window had ten per side. The old trace contains only window, caller, method and status. It cannot identify which SDK invocation produced an individual pair.

## Controlled comparison

On `wip/m5-matching-query-history` based on `892c3a89e`, dispatch Evals with `matching_trace=true`, `scenario=matching_query_history`, `iterations=5`. Only Matching changes implementation. The pinned Go Frontend and History receive a build overlay in this selector. No production source changes are needed. The trace uses one outstanding SDK query at a time. Join each `sdk-<ordinal>` result to `queries.tsv` by ordinal within the same implementation. Matching calls capture the ordinal at entry so a late response completion cannot migrate into another attempt. The report checks the totals against `calls.tsv` and rejects unaccounted calls, duplicate handler entries and missing replies. This detects repeated calls reaching the instrumented handlers, without claiming visibility into network attempts that never reached them.

In `evals/internal/scenarios/scenarios.go`, `restart` waits for `waiting` **before** stopping History. `waitForState` issues another SDK query after 50 ms when it sees `starting`. In Go `service/history/api/queryworkflow/api.go`, a query buffered before a workflow task starts can be answered with the workflow task completion. A query arriving between workflow tasks can instead call Matching directly, producing `QueryWorkflow` and `RespondQueryTaskCompleted`. A buffered query can also be unblocked and subsequently dispatched, which has a separate marker.

Actions 51947956146 at `0bc5e310e` passed five iterations per implementation. Every immediate state poll first returned `starting` via a workflow task, then `waiting` via one Matching pair. Each SDK invocation had exactly one Frontend entry and one History entry. The second invocation followed a successful state read. The separate controlled queue withheld its worker until the first query was buffered, then waited for `TimerStarted` before the direct read. Across both queues each implementation recorded 20 SDK calls, ten buffered answers and ten OK Matching pairs. Both workflows in every iteration completed after History restart with `before,signal,after` and exactly two completed activities.

Actions 51949634049 at `a6651f5bb56f572a85453eceecefabf914afcc44` added an isolated timing gate in Go History `recordworkflowtaskstarted.Invoke` before lease acquisition. During the controlled phase, the runner delays subsequent workflow task starts for at most three seconds while the harness queues the second query. The gate is process-wide and requires this isolated fixture. Releasing it after `BufferQuery` lets the worker apply the activity completion before answering. A third query after `TimerStarted` samples the same state without a pending workflow task.

| Phase | SDK calls per implementation | Typed state | Buffered answers | OK Matching pairs |
|---|---:|---|---:|---:|
| Immediate first | 5 | starting | 5 | 0 |
| Immediate second | 5 | waiting | 0 | 5 |
| Controlled first | 5 | starting | 5 | 0 |
| Controlled second, task pending | 5 | waiting | 5 | 0 |
| Controlled third, timer visible | 5 | waiting | 0 | 5 |

Each side recorded 25 SDK invocations, 25 Frontend and 25 History entries, 15 buffered answers, zero unblocks and ten direct OK pairs. The same two successful SDK reads (`starting`, `waiting`) generated either zero or one Matching pair on both implementations. No duplicate handler calls, failed queries or different caller outcomes occurred. Both sides passed ten workflow result and activity count checks after five History restarts. This reproduces the count difference through timing. The original run lacks correlation evidence to assign its precise cause.
