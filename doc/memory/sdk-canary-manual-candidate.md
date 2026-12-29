# Manual SDK canary integration

Starting at a35b44979, pick **1f8128db4** then this note. The candidate
contains both workflows with workflow_dispatch only. It includes the
common SQL checker once. Do not also pick the individual development
branches or validation triggers. No production service files changed.

| Workflow | True inputs (all others default false) | Checks |
|---|---|---|
| Temporal public SDK canary | none | 16 static service combinations with stopped SQL |
| Temporal live SDK rollback | none | Graceful signal wait with stopped SQL |
| Temporal live SDK rollback | open_sql | Graceful plus held SQL before and after replacement |
| Temporal live SDK rollback | crash | Signal-wait SIGKILL with stopped SQL |
| Temporal live SDK rollback | crash, crash_open_sql | SIGKILL plus held signal-wait SQL |
| Temporal live SDK rollback | activity_crash | Kill during attempt two with SDK activity barriers and stopped SQL |

Activity mode implies crash. The signal-wait open checks are incompatible
with a held activity. The launcher keeps the SDK isolated, checks the
owner and three peers and reads held SQL only when requested. The
reporter requires matching death records for SIGKILL and rejects them
for graceful handoffs. See the source notes for snapshot bounds, separate
visibility reads, stop conditions and original run limitations.

## Provenance and overlap

* Static workflow and [evidence](sdk-canary-static-sql.md) from fc47cc1ae.
* Live runner from 16a1eba83 includes [activity](sdk-canary-activity-crash-sql.md),
  [signal-wait crash](sdk-canary-crash-sql.md) and [graceful](sdk-canary-graceful-sql.md)
  final SQL. Its checker incorporates 96402bca4.
* f18932593 adapts da02ba017 to this live runner. Shared hooks also
  run for graceful open_sql as in f596bd1d9. See [graceful open](sdk-canary-open-sql.md)
  and [crash open](sdk-canary-signal-kill-open-sql.md).
* Pending activity SQL is separate. For a later verified integration,
  apply only its open.go and pending.go changes on this base. Reconcile
  the reporter manually to retain graceful rejection of death records,
  require SIGKILL for held activities and preserve pending-state checks.
  Only then permit crash_open_sql with activity_crash. Keep graceful
  open_sql forbidden with either crash mode. Avoid repeating the hooks.

## Candidate verification

[Actions 52467458919](https://github.com/auenkr/temporal-rs/actions/runs/52467458919/job/162310827108)
passed on 66fe0267b, which adds only a separate replay workflow to
1f8128db4. The replay workflow was removed and is not a candidate pick.
The job built the application, launcher, checker and server binaries,
checked formatting and both manual-only trigger sets, pinned the source
run and revision for each artifact and verified its archive digest.

| Retained source run | Artifact | Replayed checks | Stopped SQL summaries |
|---|---|---|---:|
| 52462119529 | 18119334100 | Static 16 arms | 16 |
| 52464399335 | 18121081936 | Graceful and 16 open snapshots | 5 |
| 52465909915 | 18122370814 | Signal-wait SIGKILL and 16 open snapshots | 5 |
| 52465557893 | 18121249552 | Activity SIGKILL and SDK attempt evidence | 5 |

Both wrong-mode controls were rejected. The graceful source run's
original reporting failure remains recorded. The combined reporter
accepted its retained evidence. This was a build and replay only.
No new cluster, database queries or live handoffs ran on the candidate.
The stopped SQL checks used retained summaries, not database dumps.
