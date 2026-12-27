# Retry stamp and late-heartbeat supplement

Prepared only, not dispatched. Branch `t3/history-activity-retry-safety` extends
`1d3b32af` (paused heartbeat run `52062080458`), not the start-race or validity
branches. Validity run `52062899984` was reported queued. No results inferred.

The previous live fixture already rejected an attempt-one heartbeat after
attempt two was delivered but before new progress. The by-ID test instead
uses a fabricated wrong attempt. The validity test reads stamps after retry;
it does not measure the change caused by failure itself.

This supplement snapshots the paused running first attempt immediately before
failure. Go's paused `RetryActivity` advances the attempt and conditionally
increments the stamp. Expect no change by default, +1 with the global setting
enabled, and a separate +1 on unpause in either mode. Recheck after takeover.
The Rust mutable-state setting exists, but runtime wiring for the nondefault
value is unconfirmed. Do not attribute any discrepancy without paired evidence.

Check typed NotFound and identical persisted ActivityInfo around a real stale
heartbeat while paused before redelivery, on delivery and after new progress.
After completion reject the final token and require the activity stays absent.
These are ordered calls, not a concurrent race or a cache-only mutation test.

After authorization, run `history_pause_heartbeat` in disposable Actions with
the existing Go baseline and History-only candidate. Run default first, then
set `EVALS_RETRY_STAMP=true` on both eval processes to select the enabled
configuration and expected delta. No trigger added; no Rust changes.
