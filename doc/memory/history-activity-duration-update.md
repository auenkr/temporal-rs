# Running activity duration updates across History takeover

Isolated branch `t3/history-activity-duration-update` starts at `3dd7270e5e54da359feb993cddeccfe076e3c666`.
Coordinator reported the parent expiration control queued as `52070429641`.
This branch retains that 14-record comparison and adds `history_activity_duration`
with its own disposable database pair, manifests and logs. Both share one build
when released. No production change or CI dispatch in this preparation.

Pinned Go `api/updateactivityoptions/api.go` changes the duration and stamp,
but not the retry expiration that `MutableStateImpl.RetryActivity` reads.
Rust `change_activity_options` and `retry_activity` appear to do the same.
Update only `schedule_to_close_timeout` via direct History **while running**
to avoid the separate rescheduling behavior of pending tasks.

- Extend 150s to 420s. A 240s delay fits the new budget but not the old one.
  Expect the original worker failure with `TIMEOUT`, not a timeout event.
- Shorten 420s to 150s. Expect admission of attempt 2 with its scheduled time
  after the new deadline but before the original expiration. This checks
  admission, not eventual delivery or enforcement of the shortened timer.
- In each direction fail once before takeover and reread the result on Go;
  separately transfer a running attempt and submit its original token to Go.
  Compare database first schedule, current duration, absolute retry expiration,
  stamp, policy and attempt. Require 16 ordered checks per leg: eight before/after
  update, two running rereads, four outcomes and two outcome rereads.

No clock equality is required. Results remain unverified; reconcile any parent
findings before triggering this branch. Artifact `history-activity-expiration`.
