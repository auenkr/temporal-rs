# Standalone Describe waits after History replacement

Baseline `52138979059` at `76ad055ec` reached Go→Go: unchanged canceled returned empty success after 4.00087 s; the scheduled token returned started transition 2 with nil error, estimated size 1058 vs 1051. Rust was not reached. Go projects `executionInfo.ApproximateStateSize` (`chasm/lib/activity/responses.go`). Log the estimate separately, compare every other response field including raw token and unknown fields, and require exact execution and CHASM SQL snapshots around the started wait and after completion. Go initializes the Outcome node at creation, so both snapshots require it.

This comparison builds on issuance revision `851daa957`. The existing standalone reads termination probe does not exercise a pre-replacement token or unchanged closed runs. Pinned Go `chasm/lib/activity/handler.go` uses PollComponent and a buffered deadline; `chasm/transition_history.go` compares execution keys and transition tips. Baseline Rust issued a token but ignored the submitted token.

The isolated selector retains the reuse gates. After replacement, resubmit the old canceled run's token with its explicit ID and require delayed empty success, not deadline error or a successor snapshot. After pickup require the original scheduled token to return the started snapshot. Require no early return for 500 ms with the started token, then complete and compare the wake response with fresh Describe. Repeat the empty-success check on the completed run. This tests resubmission across ownership changes, not survival of an open connection during shutdown, nor server-side waiter registration.

## Paired Actions evidence

- Corrected baseline `041068a5f43d57a4083b06ab4065f923f0e2e752`, run `52140433593`, job `161227873729`: Go passed in 72,207.3 ms. Rust→Rust returned populated run ID and info for unchanged canceled state after 11.789673 ms instead of delayed empty success. Later Rust cases were not reached.
- Candidate `b3f908244bcdeda46270205346207b57e92e01c7`, run `52140442326`, job `161227901051`: Go passed in 72,360.9 ms and Rust History with Go peers passed in 73,398.1 ms. The same fixture passed Go restart controls plus Rust→Rust, Rust→Go and Go→Rust. Open and closed SQL snapshots were unchanged across the read comparisons.

After the verified reuse and issuance changes, pick `beb7ec97526fe144c7dcc8f23d7e04eebac50b72` for production. Only the History standalone handler and engine differ between the paired revisions. The handler captures the caller deadline; the engine uses existing namespace timeout and buffer settings, subscribes under the lease, releases it before waiting and rechecks the transition after notification. Integrate fixture picks `026395845` then `b3f908244` preserving shared selectors; omit the empty trigger. These results do not verify malformed, cross-run or future tokens, custom timeout settings or PollActivityExecution.

## Combined M2 verification

[Paired job 161610751709](https://github.com/auenkr/temporal-rs/actions/runs/52259849977/job/161610751709)
passed at `523380db0` with the integrated activity lookup and existing
partition checks preserved. Three Go restart controls, Rust restart and
both swaps logged delayed empty responses for unchanged canceled and
completed states, a started snapshot for the scheduled token and a wake
on completion. Tokens were resubmitted after takeover. The experiment
does not establish survival of an in-flight connection.

The separate package formatting job failed in that workflow.
[Formatting recheck 52260115906](https://github.com/auenkr/temporal-rs/actions/runs/52260115906)
passed after rustfmt layout changes at `5db5a32b1`. The paired job was
not repeated. Temporary verification wiring was removed.

## M2 queue for cancellation and deadlines after replacement

Queue `t3/history-describe-wait-cancel` fixture `af5ba7a1d` then evidence
`ed7c49bed` once after the integrated Describe wait fix. The full delta
from `bb559bf9c` applies cleanly at `98a6a6695`. No Rust changes.
[Source job 161237621325](https://github.com/auenkr/temporal-rs/actions/runs/52143479823/job/161237621325)
passed all owner pairs. Explicit cancellation and client-only expiry returned
Canceled and DeadlineExceeded respectively. A propagated deadline returned
buffered empty OK. SQL stayed unchanged and the same resubmitted token woke
on pickup. This covers resubmission after replacement. In-flight survival
and internal waiter cleanup remain unverified. Combined verification is pending.

## M2 queue for pending Describe during abrupt replacement

After `ed7c49bed`, queue `t3/m2-describe-pending-swap` fixture `3e7f43781`
then notes `644741f1f` once. At `d327afeb3` the previous fixture applies
cleanly. The new waitSwap branch belongs after the gated partition checks
and before the ordinary SwapHistory fallback in pendingSwapCase. Preserve
the other selectors and keep graceful replacement evidence separate.

[Source job 161243432018](https://github.com/auenkr/temporal-rs/actions/runs/52145300060/job/161243432018)
observed nil responses and Unavailable on all twelve outstanding direct
and public requests after History was killed. The same token was explicitly
resubmitted after replacement and woke on pickup. SQL remained unchanged
through interruption and takeover. Combined verification is pending.

For outstanding work use audit `ec59eef975` at baseline `962e52754`,
superseding `ce3a6ab1d`. Recheck its list against the current integration.
At `d327afeb3` the failed-task decode correction, staged batch validation,
lease recheck, Describe issuance and waits, promotion validity, initial
and overdue StartToClose handling and both scheduler terminal mappings
are present. Staged divergent continuation (`77124d417`), renewed passive
heartbeat wakes (`a719fb6f2`) and running-reset handling remain separate.
Historical 77/79 evidence spans revisions.
