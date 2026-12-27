# M2 SDK checkpoint integration

Pick `99bea09b` (stale timer on `3a4f423d`) first unless already present, then this combined SDK commit. Do not also pick `046cb004` or `6d184d28`: both scenario files are included, without the isolated workflow. Keep the existing build, artifact upload, strict argument checks, executable checks and takeover checks. No trigger changes.

After `reset_timer` (six records, isolated partition settings) and `reset_token` (eight records, three takeovers), each SDK mode uses its own databases and matrix config with one Go takeover. Retention and clearing require four and five records respectively: verify stopped writers, original versus absent progress on replacement, then decode `2:replacement` after takeover. Expiry requires seven records: a paused started attempt unchanged beyond its heartbeat deadline, two actual HEARTBEAT retries, both deferred resets preserved across takeover before either unpause, and SDK results `1:original` versus `1:absent`.

## M2 `1b84961dc` pick order

This revision already includes the stale timer. Pick `45394321` directly, then the live-reset/cause delta on `t3/m2-history-live-cause`. Keep M2's `wip/m2-history-mixed` trigger: the combined workflow differs from `99bea09b` only in its trigger list, and the runner and scenario registry match. The Go pin, SDK module inputs, matrix config, cluster and pause/reset helpers match the isolated candidates. Do not merge isolated workflow files or pick `99bea09b` again.

`live_reset` supplies `liveResetWorkflow`, which `sdk_cause` registers, so integrate both scenario files together. The existing runner checks ten `live reset` and eight `sdk cause` records per side in separate invocations, each with a single Go takeover. The first tests raw response flags and token versus by-ID outcomes; the second requires actual SDK cancellation and fresh handlers. Neither substitutes for the other.

## Isolated Actions evidence

Retention `52075747348` and clearing `52076130929` passed both legs. Expiry `52080203240`, job `161034886125`, passed at `ea192f95ddc3c7f6f6a3420f44269efcc9b2ca31` (Go 23,080 ms; Rust History with Go peers 22,631 ms). Both legs met the seven expiry assertions above. The expiry and checkpoint scenario files and matrix config in `45394321` are byte-identical to that revision. The combined runner selects `history_activity_sdk_expiry`, requires one Go takeover, counts seven records per side and diffs the traces. This confirms scope by source comparison, not execution of the combined workflow.

SDK cause `52078726122` also passed independently. For the live-reset/cause delta use `bd2090c2` followed by `02fc15fb` (typed status correction); live reset `52080926910` remains pending at this update. Neither mode is part of `45394321`.
