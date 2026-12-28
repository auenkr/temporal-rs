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
claim. Actions verification pending; remove the branch trigger on integration.
