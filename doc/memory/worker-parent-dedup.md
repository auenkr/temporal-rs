# Parent-close recovery after losing an issued permit

Base `96eae9112c440f9790cdb6dfa26ba2e0131bce5d`, Go pin
`6f1263af4e13f70502187053004d4680d582e043`. Run the
[sequential workflow](../../.github/workflows/worker-parent-sequential.yml)
on `t3/worker-parent-dedup`. This extends [claim recovery](worker-parent-ack.md)
for one synthetic parent in a fresh PostgreSQL database with one processor slot.

## What History can deduplicate

Pinned Go checks `IsSignalRequested` on the current run in
[signal_with_start_workflow.go](../../go/service/history/api/signalwithstartworkflow/signal_with_start_workflow.go).
Rust checks `is_duplicate` in [signal_with_start.rs](../../rust/crates/temporal-history/src/engine/signal_with_start.rs).
For a repeated signal ID, `Started` reports whether the request originally
created that run. Both default `history.enableSignalWithStartRequestIdDeduplication`
to true. The closed-run check matters because the parent processor can finish
before History learns the result of the signal. An unrelated new current run
has no obligation to remember the old request ID.

[The normal-build control](../../evals/cmd/evals/parent_dedup_test.go) uses Go
built before the fixture overlay and Rust built without the routing feature.
Only Go Frontend and Matching stay running while History is stopped, reaped
and replaced against the same SQL database. No Worker polls. On both open and
terminated workflows the client discards successful results, reads the two
request IDs from history, then replays the creator and a later signal before
and after replacement. It checks run, first run, `Started`, link, and equality
of the entire event history. A new current run with a fresh request ID marks
the boundary beyond which the fixture withholds the old ID. The workflow
exports the tested revision to the next step only when all four traces agree.

## Recovery protocol in the isolated routing build

The [controller](../../evals/cmd/evals/parent_recovery_test.go) persists the
handoff UUID before any permit can leave. It stays fixed through epochs 2–5
and doubles as the signal request ID for this one batch. The [runner-only Go
client](../../evals/worker-readiness/parent_fixture.py) uses the SDK's raw
workflow service to specify that ID. The [Rust sender](../../rust/crates/temporal-worker/src/parent_close.rs)
uses it only for local dispatch under `eval-parent-routing`. Normal dispatch
and remote forwarding keep their existing UUID generation.

| SQL state | Required action |
| --- | --- |
| Epoch 2, claimed | Kill the controller before permission leaves. Resume the unissued claim after a new canary. |
| Epoch 3, issued | Discard the first HTTP 204 inside History before sending. Require a new matching denied request and reap the controller. |
| Epoch 4, uncertain | Check the tested revision, local namespace ID, fresh successor canary and absent processor. Reject stale epoch, stale proof, missing revision and repeat grants. Allow one retry with the original UUID. |
| Epoch 4, replayed | Drop the successful signal reply inside History. Keep the logical issuance count at one and persist `replays=1`. |
| Epoch 5, uncertain | Reject further sends. Only acknowledge an exact [receipt](../../evals/cmd/evals/parent_ack_test.go) with the same signal request ID, run, processor type, queue and full parent/child binding. |

The supervisor stops the final Worker before separately probing an identical
signal against the completed processor. It checks that the current run and
all 12 events remain unchanged. The termination reply fault still forces a
second activity attempt. Per-child checks cover termination, cancellation
request and abandonment.

## Limits

The test trusts the surviving supervisor, its workflow environment and the
isolated database. Empty lookup is useful only because the slot started empty,
there is one producer, retention outlasts the test and no other run can take
over. An unknown current run, an unavailable lookup, missing replay evidence
or loss of the second permit provides no authority to send again. The faults
are injected at API boundaries. Concurrent producers, delayed commits across
slot reuse, retention expiry, continue-as-new, production failover and a lost
supervisor remain outside this proof. Shared polling and DLQ handling are
unchanged.

## Verified January 2, 2027

[Baseline run](https://github.com/auenkr/temporal-rs/actions/runs/53293254076)
passed at `9949589159ac0f9e2d38ed785768691afd8aefe1` before changing the
senders. [Full run](https://github.com/auenkr/temporal-rs/actions/runs/53293533333)
passed at `0b45dee0d105ab6ca87abfe3f368d32bd31ddc18`. The follow-up applies
the runner's tested formatting patch and records these results.

* Go → Go, Go → Rust, Rust → Go and Rust → Rust History each preserved the
  original run and both signal events across eight duplicate calls per pair.
  No normal Rust History change was needed for these cases.
* Go and Rust History each passed Go → Go, Go → Rust and Rust → Go Worker
  replacements with a fresh final successor of the second kind. All six
  histories recorded exactly one lost permit and one dropped acknowledgement
  in the service logs. Every final SQL row had `claims=1`, `issued=1`,
  `replays=1`, `receipt_event=2`, `acknowledgements=1`. All six normalized
  traces matched, including the completed-processor duplicate probe.
* The [routing artifact](https://github.com/auenkr/temporal-rs/actions/runs/53293533333/artifacts/18468510566)
  includes `replay_*/trace`, binary replacement logs, `issued-before-send.json`,
  `issued-without-ack.json`, `uncertain-no-reissue.json`, `handoff.json`,
  `receipt.pb`, `after.pb` and child histories. The [pending activity artifact](https://github.com/auenkr/temporal-rs/actions/runs/53293533333/artifacts/18467272184)
  covers all three independent Go History regressions.
