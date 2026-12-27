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

## Timer ownership and late pickup

Source pin `6f1263af4e13f70502187053004d4680d582e043`. Paired baseline
`52129648294` at `16345b364` was queued when this note was written.

- History owns the terminal write. `go/chasm/lib/activity/statemachine.go:368`
  adds a stamped logical pure task at first dispatch time plus the positive
  timeout only when dispatching. Start delay shifts that origin. CHASM uses
  the earliest pure deadline for the physical wake (`go/chasm/tree.go:3246`),
  not one physical row per logical timer. `go/chasm/lib/activity/tasks.go:133`
  requires Scheduled and the current stamp. A valid wake transitions directly
  to TimedOut with retry state Timeout. `statemachine.go:640` preserves a
  prior failure as cause rather than recording a new failed attempt. Retry
  dispatch re-arms from its own dispatch time (`:441`); this probe covers
  initial pickup only.
- Matching has a separate clock. `go/chasm/lib/activity/attempt.go:53` sends
  the duration, component reference and stamp. `go/service/matching/matching_engine.go:1028`
  computes expiry from Matching's current time, not History's dispatch time.
  `go/service/matching/task_validation.go:67,208` rejects expired backlog
  entries without closing the activity. Queue expiry alone cannot satisfy
  the terminal outcome assertion.
- If pickup wins, Scheduled no longer holds and the timer is stale. If
  timeout wins, `go/chasm/lib/activity/activity.go:251` maps an invalid
  start transition or stamp mismatch to ObsoleteMatchingTask; Matching
  drops it (`matching_engine.go:1505`). Same-request replay is allowed only
  while in progress. This is not a hard wall-clock check in HandleStarted.
  The poll after observed closure tests suppression, not which layer dropped
  the task or how simultaneous pickup and expiry are ordered.
