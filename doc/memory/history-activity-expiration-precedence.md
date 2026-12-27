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
