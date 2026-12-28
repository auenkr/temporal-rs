# Non-eager standalone schedule-to-start

Separate from the non-eager heartbeat branch, based on `d008686d6`.
Existing duration/expiration scenarios target workflow activities, not this
CHASM root. Go `applyScheduled` arms `activity.scheduleToStartTimer` from
dispatch time. Its handler checks Scheduled and matching stamp, and closes
with retry Timeout directly rather than rescheduling. `applyTimedOut` writes
the outcome, not an attempt failure for a task that never started.

Leave a unique queue unpolled, require expiry on attempt one despite three
allowed attempts, then poll for five seconds and require only a fresh run
on the same queue to reach a worker. Re-read the old outcome, close time,
transition count and CHASM rows. This checks bounded public late delivery,
not direct replay of a fabricated Matching request.

## Timer ownership and late pickup

Source pin `6f1263af4e13f70502187053004d4680d582e043`. Paired baseline
`52129648294` at `16345b364`: Go passed. Rust remained Running/Scheduled
on attempt one without a poller, with no start, completion, last failure or
outcome. This is a missing History transition, not a failed late-poll gate.

Same-owner candidate `52131657233` at `5a2a1d1f2` (Rust `70082286e`)
passed both pinned Go and Rust History jobs. The evals and reusable workflow
were unchanged from `16345b364`; only the caller's push branch changed.
Unlike baseline Rust, both owners closed attempt one with ScheduleToStart
and retry state Timeout, no start or failed attempt, no late delivery during
the five-second poll, a successful fresh pickup and stable expired rows.
The Rust job also ran the `standalone_retry` filter, including the direct
stamp, early wake, duplicate wake and pickup ordering controls without
Matching. This establishes initial same-owner expiry, not restart parity.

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

## Restart boundary

Source inspection: `standalone.rs::schedule_standalone_timer` updates root
metadata and inserts a `ChasmPure` timer; `standalone/dispatch.rs` adds the
dispatch side effect without replacing pure tasks. `engine/standalone.rs`
persists the create and loads via `any_run` for timer processing. The timer
serializer preserves the archetype. Neither the same-owner public comparison
nor the direct mutable-state controls prove a cold owner can consume it.

Both jobs of `52132288405` at `4b46fc9e4` failed compiling the fixture:
the expiry duration `wait` collided with the fresh poll context. Rename
only the duration to `expiryWait`; no assertion or time limit changed.
Neither direction reached the comparison in that run.

Both `52133891984` jobs (Go `161206885189`) found logical=1 physical=0 before
replacement. The fixture compared physical visibility to the unrounded
logical deadline. Pinned `go/service/history/shard/task_key_generator.go:76`
and `rust/crates/temporal-history/src/shard/keys.rs:108` both add one
millisecond then truncate to milliseconds for a future scheduled key.
Require that exact physical timestamp (even on a millisecond boundary),
the original logical timestamp, stamp, task type, run, activity ID and
archetype. This corrects the selector, not production timer behavior.

Separate `t3/history-schedule-to-start-swap` fixture: keep Go
peers alive, stop only History while Scheduled, and decode the root logical
timer and the matching physical `TimerTaskInfo` from PostgreSQL while stopped.
Require exactly one stamp-one pickup timer and one corresponding activity
pure wake at the original deadline. Check both again under the replacement
before the 40-second deadline, verifying both executable identities and
the same unstarted run. Keep the terminal payload, late poll, fresh pickup
and post-close stability checks. Both directions require an exact swap marker.
This is same-database restart, not passive replication or promotion.

`52135386007` at `9edc1433e` passed Go → Rust and Rust → Go with those
checks. Together with same-owner `52131657233` at `5a2a1d1f2`, this verifies
four initial no-worker cases on the same Rust implementation. Neither swap
correction changed Rust. Pickup before expiry and subsequent wake delivery
are separate (`52135620320`, pending), not part of this handoff.

## M2 staging order

1. Common timeout retry base `d008686d6`. Apply heartbeat `38ad53006`
   once if absent. Pickup alone is `4b01af400..70082286e` (one commit,
   `70082286ea098ca83d60915772d9f9869b0dedf0`, including direct tests).
   Equivalent path delta: `git diff d008686d6 9edc1433e -- rust`. Do not
   replace the heartbeat files wholesale or merge the entire branch.
2. In `expire_standalone`, keep `waiting` for Scheduled, `running` for
   Started or CancelRequested, and return early only for `!waiting && !running`
   after the existing closed-run check. Do not restore the eager-origin
   restriction. Keep the stamped pickup path separate from running timers.
   In `start_standalone_attempt`, retain both running timer arms from actual
   pickup and remove only the logical pickup timer plus dispatch side effect
   in the nonduplicate block. Preserve heartbeat renewal, admission and both
   test modules. No change to passive import or retry dispatch.
3. Optional fixture delta: `git diff d008686d6 9edc1433e -- evals`
   (initial `16345b364`, swap `be282aa64`, then required fixture fixes
   `772c88f1d` and `9edc1433e`). Merge the shared workflow
   inputs and final marker steps rather than replacing the heartbeat matrix,
   renewal gates or Rust build conditions. Use `schedule_to_start: true`
   alone for same-owner, additionally `timeout_takeover: true` for swap;
   leave `timeout_retries`, `non_eager_heartbeat` and `renewal_swap` false.
   Gate the backoff marker on takeover without schedule-to-start and the
   pickup swap marker on both flags. Keep the terminal marker for both.
   Omit branch triggers `5a2a1d1f2` and `4b46fc9e4` from integration.

Neither isolated run is evidence for the merged heartbeat + pickup tree;
recheck the combined tree separately before claiming integration parity.

## Consolidated pickup and renewal candidate

On the verified operator branch at `d06ab5193`, merge the non-eager heartbeat
change `38ad53006` once and the pickup change `70082286e`. Only Scheduled
accepts the stamped pickup timeout. Paused retains its operator-only guard.
A nonduplicate start arms both running timers and removes the logical pickup
and dispatch. The passive import path is unchanged.

The earlier swap run 52132288405 stopped at a Go fixture compile error.
Fixes 772c88f1d and 9edc1433e supersede that result. In 52135386007 both
jobs 161211648052 and 161211648503 logged stamp 1, one physical wake,
preserved deadline, zero starts, attempt-one timeout, zero late deliveries
and a successful fresh activity. The logical timestamp and shard-assigned
physical wake have separate exact assertions. This establishes same-database
unclaimed expiry only. It does not establish expiry after pickup or passive
promotion. The manual history-pickup-renewal.yml caller keeps these cases
separate from same-owner heartbeat and original-token renewal. No new run
was dispatched. The combined candidate has not been validated on Actions.

## Combined verification on the operator revision

[Actions 52238341500](https://github.com/auenkr/temporal-rs/actions/runs/52238341500)
passed all eight jobs at `29efbba87`. The only difference from `540736957`
was a temporary branch trigger. The Rust, Go, eval sources and shared matrix
were unchanged. The evidence commit restores the manual caller.

Same-owner Go and Rust and both History swaps passed for each scenario.
Jobs 161541815098 and 161541815107 retained stamp 1, one physical timer and
the original pickup deadline. Both reported attempt-one timeout with zero
starts, no observed late delivery and successful fresh pickup. After actual
pickup, jobs 161541815012 and 161541814961 renewed with the original token,
remained running past the old deadline and exhausted at stamp 2 with stale
NotFound and no duplicate observed. These are local same-database checks.
They do not prove passive promotion or that an obsolete physical timer fired.
