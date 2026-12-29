# SQL checkpoints around graceful signal-wait handoffs

Use the manual Temporal live SDK rollback workflow on the
[graceful SQL base](sdk-canary-graceful-sql.md) with `open_sql` enabled.
The default is off. This option targets graceful replacement of a
single service while the SDK root waits for its release signal. Leave
it off for crash and activity scenarios. No SDK client changes.

1. The SDK first observes the open run in public visibility, saves its
   history and checks the waiting query. It writes the ready file and
   blocks until the launcher renames it.
2. After checking the process identities, the launcher invokes the SQL
   checker before SIGTERM. It repeats after the replacement starts and
   the new identities are verified, before authorizing SDK resumption.
   Both calls use the same ready file and pre-handoff SDK history.
3. Each invocation has an eight-second process bound and a shared
   five-second context for database work. It uses one read-only
   repeatable-read transaction on the execution database. Require one
   running execution and one current pointer matching namespace, run,
   workflow and shard. Decode the single branch and check every node
   and event against the held SDK history. Reject more than 64 batches,
   event gaps, a release signal, or any difference in the next event ID.
4. Read visibility once in its own read-only transaction. Require one
   row for the namespace and workflow with that run, Root type, SDK
   queue, running status and no close time. The SDK has already observed
   this open row. Visibility is asynchronous. These samples cannot prove
   atomic cross-database consistency, propagation latency, uninterrupted
   visibility or visibility history length. A missing row fails this
   diagnostic without polling or extending a deadline.
5. Compare the namespace ID, workflow, run, branch, shard, next event ID
   and deterministic history digest in the two live/*-sql.json records.
   Link them to the actual resume and final result and require the same
   open history length on both SDK reads. The existing live checks bind
   both SDK prefixes to final history. The stopped SQL pass independently
   compares the final histories with storage.

Each read also rejects five corrupted in-memory snapshots covering next
event ID, current run, closed visibility, batch position and missing
history. No control mutates the database. This evidence samples both
sides of the handoff and says nothing about the unavailable interval.

## Verification

[Service run 52464399335](https://github.com/auenkr/temporal-rs/actions/runs/52464399335/job/162300759920)
at dd326c5e7 **failed** because the final Python report invocation omitted
the results directory. The service step passed all eight handoffs, with
16 successful SQL reads and 80 in-memory rejections. Each read found four
events, next event ID 5 and running visibility. The existing final SQL
and SDK checks passed for 45 closed runs, 75 SQL and 82 SDK/process
rejections. The runner formatted open.go before building. Its formatting
patch is applied in the final source.

[Replay 52465610248](https://github.com/auenkr/temporal-rs/actions/runs/52465610248/job/162304743107)
at efeb3ab27 passed using only [artifact 18121081936](https://github.com/auenkr/temporal-rs/actions/runs/52464399335/artifacts/18121081936).
It verified the source revision and ZIP SHA-256
e7e8fb6ed9f98e656f897a02da2410f28b8582a8426d3d2ca9e58f88f3eb98d4,
ran the corrected report with the results directory and linked all
16 records to eight distinct SDK releases and results. Removing one
snapshot and changing one next event ID were independently rejected.
It also checked the five final SQL summaries and the SDK summary.
No services were repeated. This is split verification, with no claim
of a green end-to-end workflow at the final revision.
