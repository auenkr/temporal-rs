# Running standalone reset on M2

Base `ee8288075`. Reconciled the running delta from `d12e29aa3..15b577406`
and the two pending timeout controls through `f150837d4`. Keep M2's shared
lease, ownership checks, duplicate suppression, paused options and pickup
expiry. Return WriteResult through the worker path so heartbeat distinguishes
pending reset from cancellation. Reset overrides backoff on failure or expiry,
while successful completion and acknowledged cancellation keep their checkpoint.

The running_reset comparison uses four History owner pairs per outcome,
each with heartbeat retention and clearing. It covers initial eager failure,
completion, cancellation, StartToClose and renewed Heartbeat expiry. The
heartbeat expiry case uses maximum attempts one. Repeated resets, option
restoration and deferred pause are outside this evidence. Drop the isolated
push trigger on integration. Existing operator callers keep their selectors.
