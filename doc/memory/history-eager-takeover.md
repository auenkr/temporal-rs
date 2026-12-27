# Eager heartbeat takeover

Base: `c809d3bac` (same-owner timeout run `52116647335`). The separate
`history_eager_takeover` selector runs Go → Go before Rust builds, then
Rust → Go and Go → Rust on distinct executions with unchanged Go peers.
Maximum attempts is one; this is not a retry dispatch test.

Decode the root logical heartbeat and physical CHASM wake before and after
renewal. Preserve the old timer row and restore it while History is stopped
if best-effort cleanup removed it. This deliberately tests a stale queued
wake, not whether cleanup happens. Require the new PID to serve the saved
checkpoint before the old deadline and still show attempt one running three
seconds after it. Require the renewed deadline, exact timeout failure and
checkpoint, late completion rejection, stable projections, and one terminal
root write in the disposable database. The window does not prove queue
execution at an exact instant or rule out writes after the final observation.

Actions [52118932554](https://github.com/auenkr/temporal-rs/actions/runs/52118932554)
passed on `6bdcb4ed886df2a7513e38e15c51cfeb7dfe8618`. The exact marker
gate passed once each for Go → Go, Rust → Go and Go → Rust: running past
the obsolete deadline, one terminal heartbeat timeout on attempt one,
and NotFound on late completion. No production fix was needed.

M2: pick `b8f31ad81` then `07122a3ba` if absent, then `546e2765` and this
evidence note. The fixture and reusable gates match the tested revision;
the manual caller only removes the branch push trigger. Retain the
shared CHASM timer route from standalone retry; do not reapply `a4636961`
or `92fc81cb` if already included. Merge the selector into the pin gate
without dropping other scenarios. The handoff adds no production code.

## Combined History verification

On `wip/m2-eager-takeover` at `8c47d4de2`, Actions `52160837354` passed Go → Go, Rust → Go and Go → Rust. Attempt one remained running after the obsolete wake, timed out once at the renewed heartbeat deadline and rejected late completion with NotFound. The shared timeout helper also passed the original paired StartToClose and Heartbeat checks in `52160841100`. No production changes or retry dispatch coverage were added.
