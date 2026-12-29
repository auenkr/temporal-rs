# Durable SQL scanner recovery after a transient inspection

Select history_transient_only in scanner.yml. The history_transient_store
choice defaults to postgres12 and also accepts mysql8. The choice affects
only this manual scenario. It uses the existing disposable SQL crash fixture
and a scanner-only loopback proxy. The proxy returns
Unavailable once for the live execution at inventory position 2 and forwards
the other calls to real History. A separate live probe at position 180 must
succeed before SIGKILL. The outgoing worker must have committed one orphan
deletion and be waiting on a history_node lock for another.

The fixture reads the primary activity_info_maps row by namespace, workflow
and run. It checks attempt one, started identity, heartbeat timestamp and
decoded details including the SQL cursor against DescribeWorkflowExecution.
It reads the row again after SIGKILL before unlocking. The replacement must
start on attempt two after a heartbeat timeout. The original five-minute
heartbeat timeout, 35-second observation limit and inventory guards remain.

## Observations

[Actions 52628760768](https://github.com/auenkr/temporal-rs/actions/runs/52628760768)
at b62a2c48e exercised all three PostgreSQL crash jobs. The separate unit
job was excluded. All persisted checkpoints matched the API before and
after death. In each case the later probe succeeded once on each attempt.

* [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52628760768/job/162861471270)
  persisted page one with zero successes, errors and skips. Rust rejected
  the incomplete prefix and re-read both probes. It recovered the blocked
  orphan. Final counts were 5 successes, 2 errors and 197 skips.
* [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52628760768/job/162861471654)
  persisted page one with 99 skips and one error. Go resumed past the
  first-page sentinel, retained the error and recovered the blocked orphan
  on page two. Final counts were 4 successes, 3 errors and 197 skips.
* [Go to Go](https://github.com/auenkr/temporal-rs/actions/runs/52628760768/job/162861471662)
  trusted the zero-count page-one cursor. It skipped the early probe on
  retry and left the blocked orphan behind. This expected baseline had
  3 successes, 2 errors and 100 skips.

All jobs finished page three with an empty cursor. Exact tree and node
identity checks retained 203 records per table in both mixed jobs and
204 in the Go control. A returned error is accounted work within a
completed prefix. The later successful probe is replayed outside that
prefix. The proxy tracks these two runs, not every History call.

The Go snapshot here was earlier than the locked in-memory snapshot in
worker-history-transient-handoff.md. First-page deletion positions differ
by sender so that Rust can finish page one before the blocked deletion.
The final manual selector and failure-only timeout diagnostic were added
after the initial focused run.

## Final selector and MySQL 8.4

[PostgreSQL 52631764276](https://github.com/auenkr/temporal-rs/actions/runs/52631764276)
on combined f2229d1e0 passed the guard job and all three crash cases with
history_transient_only=true. The workflow, example and Go fixture matched
c098c89e3. The pre-crash probe diagnostic rejects duplicate reads or a
missing probe at the 35-second deadline. All probes arrived exactly once,
so these runs did not exercise the failure message.

[MySQL 52632295017](https://github.com/auenkr/temporal-rs/actions/runs/52632295017)
on 055ee9dab selected history_transient_only=true and
history_transient_store=mysql8. The guard job and all three MySQL 8.4
jobs passed. The fixture uses UUID_TO_BIN without byte swapping for the
two BINARY(16) keys in activity_info_maps. Only the existing disposable
loopback endpoints are accepted, PostgreSQL on 5432 and MySQL on 33306.

* [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52632295017/job/162873466842)
  persisted zero counts for page one. Rust replayed both probes and
  finished with 5 successes, 2 errors and 197 skips.
* [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52632295017/job/162873467388)
  persisted 99 skips and one error for page one. Go read only the later
  probe on retry and finished with 4 successes, 3 errors and 197 skips.
* [Go to Go](https://github.com/auenkr/temporal-rs/actions/runs/52632295017/job/162873467539)
  reproduced the read-ahead skip with 3 successes, 2 errors and 100 skips.

All six jobs matched SQL against the API before and after SIGKILL.
Each mixed handoff recovered the blocked orphan and retained exactly 203
tree and node IDs per table. The Go-only controls retained 204 including
the skipped orphan. This measures Worker takeover on a live database.
Database failover and the diagnostic's negative path remain untested.
