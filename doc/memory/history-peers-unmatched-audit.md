# Eight unmatched History PEERS rows

Frozen `d8558c22893520e22583e1f419bf2b47f7d91756`, PEERS `52179414333` artifact `18004598152`, strict union `52182024993` artifact `18003944676`. Read `history-peers/{go,rust}/calls.jsonl` for multiplicity and `baseline.json` and `rust_history.json` for successful outcomes. Both windows ran once with Go peers and only History swapped. Keep the eight exact differences and the 70/2/7 union in [the combined report](history-combined-handoff.md).

## Four Rust-only Matching keys

No evidence of duplicate delivery or extra completed work. The strict set collapses three visibility starts into one key. Raw successful calls were as follows.

| Scenario | Go starts | Rust starts | Go completions | Rust completions |
| --- | ---: | ---: | ---: | ---: |
| cancellation | 0 | 1 | 1 | 1 |
| child_workflow | 0 | 1 | 1 | 1 |
| visibility_list | 0 | 3 | 3 | 3 |
| workflow_activity | 0 | 1 | 1 | 1 |

Starts are Matching `RecordActivityTaskStarted`, completions are Frontend `RespondActivityTaskCompleted`. Neither side reported failed or canceled activity replies in these windows. All four scenarios passed on both sides.

The strongest explanation is ordinary dispatch in Rust versus eager return in Go. Focused `history_eager_peers` run `52166205428`, artifact `17998264247`, captured the same four scenarios on `552fe6837b999467398cb595fcde1d562c6a7ae7`. Both revisions pin Go `6f1263af4e13f70502187053004d4680d582e043` and have identical workflow activity commands, workflow task completion, mutable-state task generation and echo workflow code. History differences concern standalone activities, sync/replication and a malformed failure token error. The focused capture records six eager requests on each side. Go returned six inline and Rust returned none, with respectively zero and six Matching starts. The passing `evals/scripts/history-eager.py` check on that revision required six unique scenario/run/activity identities per side, one grant or start each, and a matching completion by scheduled event and attempt one. This reproduces the counts without a second delivery.

The frozen trace records caller, peer, scenario, method, code and message only. It cannot establish per-run uniqueness or exclude duplicate persisted events. The focused capture is independent corroboration, not a database audit of the frozen executions. A fresh run cannot reconstruct those executions. No additional dispatch was needed to explain the rows. For a future persistence gate count scheduled, started and completed events by run and scheduled ID alongside the delivery join. Separate eager implementation `ba01e8bbc` in `52171148861` already demonstrates inline parity and persisted fallback controls on another revision. Do not attribute that change to this candidate.

## Two Go-only and two Rust-only Describe keys

`queue_executors` has two Frontend `DescribeWorkflowExecution` observations per side with interceptor code `Unknown` and the same missing-execution text except for distinct workflow and run IDs. Workflow prefixes are `5410ee67`, `d822f111` on Go and `a7a99e4a`, `d30eb6a5` on Rust. Both scenarios passed. This fits the closed and running delete checks in `evals/internal/scenarios/queue_executors.go`, where `wantDeleted` requires typed NotFound and visibility removal. The interceptor value alone cannot establish wire status. Preserve literal IDs and codes in the checker. Both methods also have paired OK observations elsewhere.

## Follow-up on persisted activity events

The [focused PostgreSQL comparison](history-peers-activity-events.md) checked
all twelve activity identities in fresh executions on the frozen runtime.
Its Rust Matching route applies only to that runtime. M2 supports inline
dispatch, so its eager checks retain their own routing expectations.
