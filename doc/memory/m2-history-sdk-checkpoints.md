# M2 SDK checkpoint integration

Pick `99bea09b` (stale timer on `3a4f423d`) first unless already present, then this combined SDK commit. Do not also pick `046cb004` or `6d184d28`: both scenario files are included, without the isolated workflow. Keep the existing build, artifact upload, strict argument checks, executable checks and takeover checks. No trigger changes.

After `reset_timer` (six records, isolated partition settings) and `reset_token` (eight records, three takeovers), each SDK mode uses its own databases and matrix config with one Go takeover. Retention and clearing require four and five records respectively: verify stopped writers, original versus absent progress on replacement, then decode `2:replacement` after takeover. Expiry requires seven records: a paused started attempt unchanged beyond its heartbeat deadline, two actual HEARTBEAT retries, both deferred resets preserved across takeover before either unpause, and SDK results `1:original` versus `1:absent`.

## M2 `1b84961dc` pick order

This revision already includes the stale timer. Pick `45394321` directly, then the live-reset/cause delta on `t3/m2-history-live-cause`. Keep M2's `wip/m2-history-mixed` trigger: the combined workflow differs from `99bea09b` only in its trigger list, and the runner and scenario registry match. The Go pin, SDK module inputs, matrix config, cluster and pause/reset helpers match the isolated candidates. Do not merge isolated workflow files or pick `99bea09b` again.

`live_reset` supplies `liveResetWorkflow`, which `sdk_cause` registers, so integrate both scenario files together. The existing runner checks ten `live reset` and eight `sdk cause` records per side in separate invocations, each with a single Go takeover. The first tests raw response flags and token versus by-ID outcomes; the second requires actual SDK cancellation and fresh handlers. Neither substitutes for the other.

Retention `52075747348` passed both legs. At review, clearing `52076130929` and cause `52078726122` were outstanding, expiry and live reset undispatched. This is a source compatibility review, not integrated evidence. Hold verification pending isolated results.
