# RecordChildExecutionCompleted: direct success and replay

Follow-up to the frozen History inventory, not a rerun of the other RPCs. [Paired Actions 52118161089](https://github.com/auenkr/temporal-rs/actions/runs/52118161089/job/161156535917) passed at `11a7391e4828be1c5a661b71a4ec431cc296cc5f`. Both pinned Go and Rust History with Go peers emitted direct `RecordChildExecutionCompleted` OK on `127.0.0.1:7234` before any History replacement. The prior success-only change also passed in 52116873380.

`history_record_child` uses real linked parent and child rows (initiated 5, started 6). After the existing rejection checks it delivers a synthetic successful close with result `direct-completion` while the child waits. It requires an empty OK response, the parent reaching recorded state, removal of the pending SQL row and the child still waiting. Only then does the actual child close with `hello`. The parent returns `direct-completion`, not `hello`.

On each original owner and again after History-only replacement with Go, exact accepted replay, actual close and current-run fallback all return typed NotFound `Pending child execution not found.` Parent SQL version 10 and next event 14 stayed unchanged across both phases in both lanes. History checks require one linked initiation, start and completion. After parent close the request returns NotFound `workflow execution already completed`.

M2: cherry-pick `a3c6aab77` then `11a7391e4` on the inventory base `50360dec7`; skip branch-only trigger `c83f8a89e`. Classify this RPC as direct OK plus matched errors. No Rust change indicated. This proves receiver behavior, not natural transfer timing, missing-start races or other terminal causes. The separate `history_verify_child` fixture retains natural completion coverage.

## Incremental HistoryService inventory

The [frozen inventory](history-rpc-inventory.md) counted `RecordChildExecutionCompleted` as error-only. Artifact `17979797844` from job `161156535917` shows direct OK in both `go.trace` and `rust.trace` before the child closed. Each trace records three replay checks per phase with parent version 10 and next event 14 unchanged. The fixture requires typed NotFound on all three paths.

Counting this method once raises historical success evidence from 75 to **at least 76 of 79** distinct methods, including indirect successes. The frozen inventory remains unchanged. These results span multiple revisions. `InvokeStateMachineMethod` remains rejection-only on the pinned registry.
