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

Actions evidence pending. Apply after the eager timeout fixture; retain the
shared CHASM timer route when integrating with standalone retry.
