# Direct activity administration

Base: `68ee3ba3cefa0f70068e454047a03b6a1b0c14d7`. `history-activity-admin.yml`
selects `history_activity_admin` on the paired disposable PostgreSQL runner.
Both sides build from one checkout. Only History changes; the baseline also
restarts Go History twice. The runner verifies the service executables.

Unlike `pause_handoff`, the four mutations go to History on port 7234.
Each owner rejects a missing ID with Go's NotFound message, replays a pause,
updates two masked fields and resets the attempt while keeping the pause.
Check both public Describe and database mutable state before and after each
swap. The incoming owner restores scheduled options by type, unpauses and
delivers attempt one to Go Matching despite the one-hour retry interval.
Failing it again should leave attempt two, unpaused, with original options.

This is a single pending activity and graceful process replacement, not
multi-activity selection, crash recovery, replication or failover. The checks
are expected behavior, not a passing result until Actions confirms both legs.

Run `52058875312` was reported queued for `b3369277b` (original fixture).
The subsequent source audit adds a distinct-ID pause conflict check against
`go/service/history/workflow/activity.go` (`FailedPrecondition`, `activity is
already paused`), validates restoration before unpause, and checks database
pause-info presence, activity ID and unmasked retry/heartbeat settings. Use
the new head's run for these assertions, not the earlier queued run.
