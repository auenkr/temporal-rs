# Local standalone ID reuse after cancellation

M2 base `b134bffd0` includes local reuse guard `b2578d6ea`. Run `52199088870`
tested successful eager reuse and lost-ack cancellation separately. This
selector requests cancellation of started standalone work, acknowledges it
with worker details and replaces History before replaying the start request.
Require the original run on identical replay, a distinct ALLOW_DUPLICATE
successor, preserved cancellation reason, requester, details and close time,
and exact NotFound for old completion and cancellation tokens while the new
run is active and after it completes. Compare both executions, CHASM nodes
and current pointer across each stale call. No replication or concurrency
claim.

Actions `52219410601`, paired job `161481535617`, passed at
`1bbc6ee9b7dcd1916b05bde464f05407cf872114`. The all-Go lane ran three Go
restarts; the Rust History lane ran Rust → Rust, Rust → Go and Go → Rust
with Go peers. Both passed the predecessor, successor and stale-call checks
above. No new production change was required.

M2: take the selector in `evals/cmd/evals/main.go` and shared fixture in
`evals/internal/scenarios/history_standalone_reuse_token.go` from that SHA.
Append `history_standalone_reuse_canceled` once to the existing
`history-reuse-cancel.yml` matrix, retaining successful reuse and both lost-ack
controls. Omit the temporary `history-reuse-after-cancel.yml` caller. The
paired job ran only the new selector, not the expanded matrix.
