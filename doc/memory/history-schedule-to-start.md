# Non-eager standalone schedule-to-start

Separate from the pending non-eager heartbeat branch, based on `d008686d6`.
Existing duration/expiration scenarios target workflow activities, not this
CHASM root. Go `applyScheduled` arms `activity.scheduleToStartTimer` from
dispatch time. Its handler checks Scheduled and matching stamp, and closes
with retry Timeout directly rather than rescheduling. `applyTimedOut` writes
the outcome, not an attempt failure for a task that never started.

Leave a unique queue unpolled, require expiry on attempt one despite three
allowed attempts, then poll for five seconds and require only a fresh run
on the same queue to reach a worker. Re-read the old outcome, close time,
transition count and CHASM rows. This checks bounded public late delivery,
not direct replay of a fabricated Matching request. Actions evidence pending.
