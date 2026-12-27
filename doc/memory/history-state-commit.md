# Closed snapshot versus concurrent owner commit

`t3/history-state-commit` extends the preserved `5ea5d41eb` handoff. Paired
Actions 52092544999 passed at 7a17e058a37ac5ee030bac54b5a4aed21c23319a.
Job 161074488156 ran pinned Go 6f1263af4e13f70502187053004d4680d582e043.
Job 161074488546 replaced standby History only. Both used `state_backfill`
with disposable PostgreSQL 17.5 and a real replicated continue-as-new.

Both shard implementations default to one persistence operation at a time.
Holding a write while waiting for another to enter SQL can therefore time
out (52089992816, 52090259401, 52090985734). The paired workflow sets
`history.shardIOConcurrency` to 4 for both implementations. No production
setting or runtime code changed. The earlier independent lock probe was
removed. The final test requires the real continuation RPC.

The standby installs a trigger restricted to the stale version 1 root on
shard 1. The driver waits for the trigger's transaction advisory lock and
checks the stale execution is still invisible before moving the version 11
owner. The trigger records its evidence transactionally and times out if
the required database condition is absent. The harness drops the fixture
objects after each case.

- `append` holds the first history node until the successor is visible in
  current_executions. Rust reads the old owner in newer_snapshot_owner
  before persistence appends history. The successor therefore commits
  between that decision and the stale execution transaction. Go backfills
  history before NDC selects its owner, so its equivalent SQL ordering
  exercises an earlier stage of the Go request.
- `commit` holds the stale executions insert after the current row is
  locked. The original owner must still be current inside this transaction.
  The trigger waits for pg_blocking_pids to identify its own backend as
  blocking a current_executions lock request. Go observed blocker/waiter
  1343/1342 and Rust 3148/3150. The Rust waiter ran SELECT FOR UPDATE.
  Once the insert commits the continuation can advance current.

In both orders BypassCurrent stored the older root without assigning it
ownership. SQL and local histories, previous owner closure, current running
successor, branch and clock checks survived duplicate delivery and cold Go
takeover with no extra fetch. All six triple orders and the three malformed
snapshot tests remained green. These checks cover two controlled PostgreSQL
interleavings, not all possible schedules, owner deletion, other databases,
newer incoming snapshots or sustained contention.
