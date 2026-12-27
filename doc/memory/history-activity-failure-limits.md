# History retry failure retention by namespace

Branch `t3/history-activity-failure-limits` starts at `68ee3ba3`, not the retry
stamp branch. Production pick `6a5a29c566588067bf4cb4263734e9d4f4a283a3`
binds all four namespace settings in the History factory. If combined with the
stamp pick, preserve both groups around `execution_timer` in the factory.
The defaults remain 2048/4096 bytes per failure and 2/4 MiB per workflow
(warning/error). Aggregate warning was missing; it logs without changing data.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043`, `service/history/workflow/mutable_state_impl.go`,
`truncateRetryableActivityFailure`: exclude the failure being replaced, test
aggregate error first (strictly greater, zero disables), then aggregate warning.
A failure must exceed **both** per-item thresholds to be wrapped. The cause
uses the error budget even if warning is higher. Aggregate overflow instead
uses a 128-byte budget and depth zero without a server wrapper.

One Actions job builds once and compares fresh PostgreSQL all-Go and Rust-only
History legs, Go peers. Three namespaces share each cluster. The 14 workflows
cover serialized sizes 4095/4096/4097 by default, 511/512/513 with warn/error
256/512 and 512/256, totals 767/768/769, simultaneous overflow and zero total
limits. Input sizes are checked before sending. Compare every pending retry's
attempt and complete failure proto to pinned Go helpers in database mutable
state, then repeat under a fresh Go owner. Require 28 ordered records per leg.

Coordinator confirmed Actions run `52067981836` passed at
`aa9f98c38042f373a3bad8707545b7f84d5363e9` (artifact
`history-activity-failure-limits`). This validates the original namespace
boundary pair only, not the subsequent four-pair integration. This checks
retention, not log counts, throttling, metrics, negative config values, live
reload, replacement of a previous attempt's failure or the default 4 MiB edge.
