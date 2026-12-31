# Recovering query membership through Temporal APIs

[Focused Actions 52870983154](https://github.com/auenkr/temporal-rs/actions/runs/52870983154)
passed `TestQueryLedger` in 17.49 seconds on `2bf243b2c818e996b9728945b3098876ad12888b`.
The first run stopped on import ordering. The staging push trigger was removed
once green. Dispatch `worker-query-ledger.yml` without inputs after registration.

The [fixture](../../evals/worker/testdata/query_ledger_test.go) replaces the
[SQL ledger](worker-batch-live-ledger.md) with service calls. PostgreSQL is
still the servers' backend. Only schema setup requires a database tool.

* List running workflows by an eleven-ID visibility query in pages of two.
  In this stable fixture wait for the expected pairs, sort by workflow ID,
  then save the observed workflow and run IDs as input to an unpolled job.
* Cancel three, recording only two credits as job signals. Independently cancel
  a twelfth run outside the query with the same identity and reason. Replace
  History and read the job's start and signal events from the public API.
* Compare the third target with the control after retrying the latter under
  the batch ID. Check the persisted winner for each exact run through
  `AdminService.DescribeMutableState` using `DatabaseMutableState.ExecutionInfo`.
  Require `CancelRequested` and the expected `CancelRequestId`. Validate one
  request and one canceled close per run. Read back all credits and reject
  duplicate or out-of-manifest signals.

| Live History | Frozen pairs | Saved | Fresh running query | Final credits | Control credit |
| --- | ---: | ---: | ---: | ---: | ---: |
| Go 25911 to Rust 26038 | 11 | 2 | 8 | 11 | 0 |
| Rust 26038 to Go 26149 | 11 | 2 | 8 | 11 | 0 |

**Membership is recoverable if recorded before mutation.** The public start
input and signals survived. Re-listing alone gives only 2 + 8. This test
restarts pagination and does not exercise a saved visibility cursor. It does
not establish snapshot isolation across changing pages, payload capacity for
large jobs, or atomicity between cancellation and credit.

**Attribution needs more than public cancellation events.** The third target
and control had protobuf-equal cancellation request attributes and no event
links. Retrying the closed control returned success. The privileged server
RPC distinguished the winners in both directions. The test assumes trusted
unique request IDs and intact mutable state. It does not establish ordinary
Worker access to that RPC. Missing state, denied access or an unrelated ID
must leave credit unresolved. The control is outside the manifest and tests
the evidence comparison independently of membership exclusion.

The Go coordinator and Frontend remain up during History swaps. This models
a missed credit without killing a batch Worker. The [strict Worker gate](worker-batch-count-parity.md)
remains open. No runtime or gate change follows from this experiment.
