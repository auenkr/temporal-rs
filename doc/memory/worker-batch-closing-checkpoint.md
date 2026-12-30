# Closing targets: isolate the page boundary

At `88e097ff3` (Go `6f1263af4`), `page.done` and `recordCompletedPages`
in `go/service/worker/batcher/activities.go` and Rust `Pages::record` both
require a complete prefix. Even if the third success reaches the result
handler and the resulting progress is saved immediately, the checkpoint
still contains two successes and the token after page one. Neither a lost
heartbeat nor a failed count is necessary to explain this outcome.

The paired tests feed three successes across two two-row pages, discard
the pages, then collapse the retry list into one page. Eight eligible rows
give ten reported successes; nine give eleven. These are characterization
checks, not acceptance of ten as correct. Membership is supplied, not
measured. See [live evidence](worker-batch-count-parity.md) for the missing
target and the still-failing eleven-history gate. A target closing for an
unrelated reason could leave identical progress and retry membership, so
the estimate alone cannot recover attribution. No runtime change proposed.

Actions runner only, from the repository root with Go checked out:

```sh
(cd go && go test -overlay=../evals/worker/testdata/closing/overlay.json ./service/worker/batcher -run '^TestClosingTargetCheckpoint$' -count=1)
(cd rust && cargo test -p temporal-worker --lib closing_target_checkpoint)
```

Both commands passed with exactly one test and formatting checks in
[52734284618](https://github.com/auenkr/temporal-rs/actions/runs/52734284618)
at `ba03c310a` (workflow-only delta from `ab308372b`).

## What a replacement can recover

Go `processWorkflowsWithProactiveFetching` and Rust `process_pages` both
re-list from the saved token for queries. For explicit lists they rebuild
the page from the request. The replay eval supplies visibility pages and
Frontend responses; it runs Go's coordinator with its real task processor
and Rust's batch activity. It does not start a server or interrupt a process.
The token numbers and target labels are synthetic, not live SQL cursors.

| Restart | Saved successes | Inputs to the replacement | Expected successes |
| --- | ---: | --- | ---: |
| query | 2 | token 2, w2 through w9 | 10 |
| unsaved query | 0 | empty token, w0 through w7 | 8 |
| explicit list | 0 | empty token, w0 through w10, last three return NotFound | 11 |

[52735182310](https://github.com/auenkr/temporal-rs/actions/runs/52735182310)
passed the initial two-arm replay at `f9328724f`.
[52735636525](https://github.com/auenkr/temporal-rs/actions/runs/52735636525)
passed all three arms at `3f99efb59`: each Worker reported the counts
above with zero errors. All 27 calls per Worker matched each other and
the independent Python UUIDv5 oracle over the nil namespace and
`job:cancel:<workflow>:<run>`. The comparison sorts but does not deduplicate.
The final manual-only `worker-closing-checkpoint.yml` combines the separately
verified checkpoint and replay filters for reuse after merge; that combined
dispatch was not run.

The last two arms hold the estimate (11), saved counts and cursor fixed.
Only the list retains the three closed runs. Both Workers treat NotFound
as a successful task, not evidence that the batch caused the closure.
NotFound is an injected missing-run response, not the normal response
for retained closed runs. Go `service/history/api/requestcancelworkflow`
and Rust `temporal-history/src/engine/signal.rs` return success without
writing another event for loaded finished runs or prior requests.
The [earlier live explicit handoff](https://github.com/auenkr/temporal-rs/actions/runs/52508412346/job/162447676148)
also checked histories and SQL in both mixed directions. Unlike this
fixture it did not have a zero-saved query control.

For an opt-in, bounded set, submit typed workflow `TargetExecutions` with
both business ID and run ID, no query, and a stable job ID. Both Frontends
enforce the namespace limit (default 1,000) and mutually exclusive selectors.
Do not silently convert a submitted query: pre-listing changes the time of
selection, can exceed the request limit, and changes what Describe returns.

## Why a Worker-only repair cannot guarantee attribution

Compare two crashes after saving two successes: one after canceling w10,
the other before calling it while another client cancels w10. Both can
produce the same remaining list, estimate, and progress. Even if the run
is known, the public cancel-requested event has cause and identity but no
request ID. Another client can supply the same values. Go History stores
`CancelRequestId` on active mutable state, not the event
(`go/service/history/workflow/mutable_state_impl.go`); Rust does the same
in `temporal-history/src/workflow/mutable_state/close.rs`.
Matching identity, reason, final state or a repeated successful RPC is
therefore not proof. Smaller pages still leave a crash window after the RPC.

Strict query recovery needs durable information **before** a run disappears.
One design to evaluate jointly in Go and Rust is a durable per-job manifest
of selected workflow/run pairs before issuing their calls, with idempotent
replay and a committed boundary for retiring each page. That recovers task
accounting under today's NotFound rules, not causal attribution. If the
contract requires proving which batch canceled the run, also persist the
winning request ID atomically with the effect, available across failover.
An unmodified Go successor cannot consume a Rust-private manifest. Keep
the live gate open until a shared design passes all four directions and an
unrelated-closure control without changing query semantics.

## An incomplete page also blocks later completed pages

[Focused Actions 52837126206](https://github.com/auenkr/temporal-rs/actions/runs/52837126206/job/163561184979)
on `1c8ed5356` passed all three tests per Worker, formatting, the six
serialized checkpoint comparisons and the 27 cancellation IDs per Worker.
The earlier run 52836407545 missed the first Rust call in log extraction
because the serial test label shared its line. The parser now retains it.

With two targets per page, feed successes from pages 0, 0, 1, 2, 2, 1.
Both Workers serialize success counts 0, 2, 2, 2, 2, 6. After five results
page 2 is complete but page 1 has only one result. The saved token is
still `2` and current page is 1, identical to the state after two results.
The final result advances through both pages together to token `6`, page 3.
This tests result ordering directly. It does not claim the live failure
observed five cancellations or that visibility always removes those rows.

The heartbeat fields cannot distinguish these two interruption points.
More frequent saves of the same progress cannot recover the three results.
Counting the later page without recording its membership would also risk
double counting when the cursor replays it. A Rust-only counter adjustment
would diverge from Go. Keep the [strict live gate](worker-batch-count-parity.md)
at eleven and require an unrelated-closure control for a shared repair.
