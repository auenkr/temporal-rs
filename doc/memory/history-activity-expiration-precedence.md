# Uncovered ScheduleToClose precedence across activity retries

Source inspection only, pinned Go `6f1263af4e13f70502187053004d4680d582e043`
and Rust at `2eb0c6c347a33f4d0d8e817ae88728abf5f1f3b9`. Queued run
`52069870467` exercises heartbeat retention, not these precedence cases.
No ordinary-input precedence disagreement established. These are missing
paired observations, not runtime failures.

## Competing reasons for termination

- With a retry policy, an actual ScheduleToClose timer returns `TIMEOUT`
  before retryability and maximum-attempt checks. A heartbeat or StartToClose
  timer that fires first instead checks maximum attempts before testing whether
  the next retry would fit. At the attempt cap expect the original timer type
  and `MAXIMUM_ATTEMPTS_REACHED`, even if another retry could not fit. Below
  the cap, insufficient time produces ScheduleToClose and `TIMEOUT`. Test the
  same excessive delay via explicit worker failure: the event stays failed.
- Go `workflow/timer_sequence.go` and Rust `workflow/timer_sequence.rs` sort
  by deadline, scheduled ID, then numeric timeout type. On an exact same-ID
  tie StartToClose and ScheduleToStart precede ScheduleToClose; Heartbeat
  follows it. This is not the order the timer candidates are constructed in.
  An equal ScheduleToStart/ScheduleToClose on the initial unpolled attempt is
  a useful natural tie. Do not infer exact ties from millisecond firing logs.
- Both backoff helpers reject only a retry strictly after expiration. Go
  `MutableStateImpl.RetryActivity` reads the clock once for the new scheduled
  timestamp and again for fit; Rust `activities.rs::retry_activity` reuses
  one reading. A moving clock at the boundary could change admission. Use
  controlled clock comparisons at equality and just beyond it, not a wall-clock
  race. No reproducible discrepancy demonstrated.

## Durable deadline versus retry dispatch

- Both initially derive `RetryExpirationTime` from the first schedule plus
  positive ScheduleToClose. Retry changes `ScheduledTime`, not the original
  deadline. A pending second attempt left unpolled across Go takeover should
  expire against `FirstScheduledTime` with no new start, the retained prior
  cause, removal of the activity and one workflow task. Inspect all three
  timestamps before and after ownership changes. For legacy records missing
  `FirstScheduledTime`, both timer builders fall back to `ScheduledTime`.
- Go `api/updateactivityoptions/api.go` and Rust `change_activity_options`
  replace the duration and invalidate timer metadata without recomputing the
  stored retry expiration. Test extension and shortening **while running**
  before failing the attempt: backoff admission can use the old deadline while
  the timer uses the new duration. Compare the two persisted values across
  takeover rather than assuming the new timeout resets the retry budget.
- Neither Go `executeActivityRetryTimerTask` nor Rust `prepare_activity_retry`
  independently checks the expiration timestamp before dispatch. Admission at
  equality does not guarantee delivery: timeout and retry are separate queue
  tasks. For a delayed owner restart with both due, distinguish dispatch from
  accepted start and assert one terminal result, not a fixed queue winner.

## Isolated paired verification

`t3/history-activity-expiration-paired` adds `history_activity_expiration`
without production changes. A single Actions job builds pinned Go and Rust
once, uses fresh PostgreSQL databases per leg and changes only History. The
timeout retention branch remains separate. Artifact `history-activity-expiration`
contains the revision, config, process reports, logs and comparison when available.

- Two worker failures and two heartbeat expirations use a 120s initial and
  maximum interval against 60s ScheduleToClose. With one allowed attempt the
  cap wins, preserving the heartbeat type. With three allowed attempts the
  delay cannot fit: worker failure stays failed; heartbeat becomes ScheduleToClose.
- Two unpolled retries have 8s backoff and a 20s or 65s total budget. Their
  ScheduleToStart duration is budget minus 2s, so the second attempt's start
  deadline trails the original close deadline by at least 6s. The shorter run
  must expire on the original owner; the longer must still be pending on Go
  takeover. Verify the first schedule, retry schedule, unchanged expiration,
  retained worker cause, absence of a second start and one new workflow task.
- Require three pending checks and eleven terminal reads per leg, including
  Go rereads of all five prior terminal states. Compare exact event attributes
  against pinned Go and diff ordered summaries. No assertion depends on an
  exact clock tie. No option updates, artificial clock injection or delayed
  double-due restart in this job. Result pending at push, not a pass claim.
