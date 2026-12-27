# InvokeStateMachineMethod at Go 6f1263af4e13f70502187053004d4680d582e043

**Rejection-only.** The pinned server has no registered remote method. Keep this classification separate from successful HSM timer, outbound, or CHASM calls. This confirms the earlier `history-wave2.md` and `history-rpc-inventory.md` findings against the direct capture revision.

## Reachability

`go/service/history/handler.go` at line 2438 gets the shard and engine before passing the method name, reference and bytes to `Registry.ExecuteRemoteMethod`. Earlier shard or engine errors can still surface. A search for `RegisterRemoteMethod` and `remoteExecutors` across all tracked Go sources in this pin yields only `service/history/hsm/registry.go`. The private map starts empty at line 55. Its sole insertion is inside `RegisterRemoteMethod` at line 124, with no callers in the tree. At line 200 a miss returns `ErrNotRegistered` wrapped with the supplied name before input decoding or executor invocation. Changing the operation reference, payload or workflow cannot create a successful lookup. Revisit registration sites on a Go pin change.

The Rust override in `rust/crates/temporal-history/src/handler.rs` resolves the engine and then returns the same Unknown message. No runtime or checker change is needed at this pin.

## Paired evidence reused

Actions HANDOFF 52173449835, artifact 18001827657, tested 9265146923460cb9e81dc8da48028bd6ed3f71d3. Both default and legacy DLQ histories recorded the same three outcomes on Go and Rust at 127.0.0.1:7234. `checkRemoteMethods` in `evals/internal/scenarios/history_baseline.go` requires nil response, gRPC Unknown and exact text for each call.

| Existing request | Exact message |
| --- | --- |
| Explicit run, Nexus operation reference, input `ff` | `executor for remote method Complete: not registered` |
| Explicit run, empty method and no reference | `executor for remote method : not registered` |
| Missing workflow, no run ID | `executor for remote method missing.method: not registered` |

The probe compares the existing run's entire `DescribeMutableState.DatabaseMutableState` protobuf before and after the group with `proto.Equal`. This establishes unchanged persisted state for that run across the group. It does not inspect every SQL table or take a snapshot between calls. Single-revision checker 52175587365, artifact 18002535578, reported `rejection-only` for both windows with zero unmatched rows. No additional dispatch was needed.
