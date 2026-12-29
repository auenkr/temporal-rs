# History scanner lookahead and safe retries

This supersedes the page drain limitation in worker-history-inspection-pool.md.
Go 6f1263af4e13f70502187053004d4680d582e043 loads pages through the paging
iterator while ten workers inspect rows. Its history scavenger updates
CurrentPage and NextPageToken on fetch. SQL orders by shard, tree and branch
and resumes strictly after the last key. Deleting earlier keys does not
shift that boundary.

Rust now admits one additional page while older inspections are pending.
Both pages share ten slots and one rate limiter. The scanner polls outstanding
inspections during SQL reads and permit waits. Counts and cursors become
eligible for heartbeat only as consecutive pages finish. Cancellation drops
the outstanding futures. Reads that failed stop further loading while already
admitted work drains. A retry may revisit completed work after the saved
boundary. Cancellation cannot undo an RPC already committed by a peer.

## Actions evidence at 7330b29a0

[Paired control 52617601832](https://github.com/auenkr/temporal-rs/actions/runs/52617601832/job/162823590234)
blocked row 99 of 200. Both implementations reached all 100 inspections
on page two before release. The prior serial page drain allowed none.
Go's in-memory progress showed 199 successes and page three, the empty
terminal page. This observation alone does not prove a durable heartbeat.
Rust had fetched only two pages and still advertised zero completed pages.
After cancellation, retry from that heartbeat visited every row exactly
once on the new attempt. Normal drain also returned 200 successes and
three pages. The filtered Rust suite passed 38 tests with three ignored.
The job subsequently failed on one test line wrap. The corrected
[format check 52619503588](https://github.com/auenkr/temporal-rs/actions/runs/52619503588)
passed at e670c3572.

[PostgreSQL recovery 52617601834](https://github.com/auenkr/temporal-rs/actions/runs/52617601834)
passed both focused jobs. The separate unit job was excluded.

* [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52617601834/job/162823590553)
  killed Go with page one advertised and zero accounted rows. Rust restarted
  from the beginning because the advertised full page was incomplete.
* [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52617601834/job/162823591068)
  killed Rust with page one complete and 100 age skips. Go resumed at the
  saved token. Both jobs required an already committed deletion and a
  second delete blocked by a SQL lock before SIGKILL.

Both replacements finished on attempt two after heartbeat timeout with
three successes, two expected errors, 199 skips, three pages and no cursor.
The remaining tree and node checks passed. The overlap test measures
progress under a stalled row. Sustained database throughput was not measured.
Stock activation and guards are unchanged.

## MySQL checkpoint recovery

[Actions 52620360463](https://github.com/auenkr/temporal-rs/actions/runs/52620360463)
at c2affbfc5 ran the same prefetch implementation on disposable MySQL 8.4
with the mysql8 plugin. All four focused jobs passed. The separate unit
job was excluded. Every crash required one committed deletion, a second
delete waiting on an InnoDB lock, a persisted heartbeat, SIGKILL and
confirmation of rollback before recovery on attempt two.

* [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/52620360463/job/162833031296)
  advertised page one with zero skips and successes. Rust discarded the
  incomplete checkpoint and recovered the blocked orphan.
* [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/52620360463/job/162833031608)
  advertised page one with all 100 age skips. Go resumed past the changed
  first-page sentinel and recovered the blocked second-page orphan.
* [Go to Go](https://github.com/auenkr/temporal-rs/actions/runs/52620360463/job/162833031909)
  reproduced the pinned read-ahead issue. Go resumed past the blocked
  orphan and retained 204 records per table. The control explicitly expects
  this extra branch, two successes, two errors and 101 skips.
* [Fresh and resumed scans](https://github.com/auenkr/temporal-rs/actions/runs/52620360463/job/162833031857)
  matched for Go and Rust with four successes, two errors, 101 skips,
  two pages and exactly 105 records in each inventory table.

Both mixed handoffs matched PostgreSQL with three successes, two errors,
199 skips, three pages and an empty final cursor. Exact branch ID checks
confirmed 203 records each in history_tree and history_node. The live
execution stayed running and the terminated control remained terminated.
These trials cover process death with a SQL row lock and heartbeat timeout.
They do not measure database failover or sustained throughput.
