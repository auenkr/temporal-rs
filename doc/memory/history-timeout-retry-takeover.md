# Timeout retry takeover preparation

Fixture only, based on `3314454c3`. Same-owner candidate `52121663825`
and baseline `52121273449` were pending at preparation. No takeover run yet.

Use `history-timeout-takeover.yml`, not the failure-driven swap selector.
Each matrix leg swaps History after heartbeat expiry and swaps back on a
different activity after start-to-close expiry. Opposite initial owners
give both directions per timeout. Go Frontend, Matching and Worker remain.
Only swap mode extends retry delay to 40 seconds for membership convergence.
Before restarting, decode the persisted attempt, stamp, prior timeout and
deadline. Require the replacement executable to serve the same checkpoint,
deadline and failure before due, with byte-identical CHASM rows. The existing
retry gates then require actual Matching pickup and terminal exhaustion.
No synthetic failure, duplicate timer insertion or retry deadline rewrite.

The isolated verification branch imports the Rust changes from M7
`c05b27011` (failure swap evidence
`52120048067`) writes scheduled dispatch as CHASM, unlike the CHASM_PURE
wake on `1f748b264`. Preserve M7's `persist_standalone_dispatch` call when
resolving `standalone/retry.rs`; retain timeout timer cleanup before it.
Keep M7's failure matrix separate so the extra restart axis does not repeat
timeout jobs. Do not pick the verification-only dependency again on M2.
