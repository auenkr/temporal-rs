# Matching activity expiry through real History and persistence

The `matching_task_expiry` scenario uses a private namespace, one activity
queue and separate workflow queues. Each process pairing starts with fresh
databases. It uses the ordinary priority store and one root partition.
The departing peer stops gracefully and both the Frontend and History
membership views must converge before the replacement starts.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` normally derives the
Matching timeout from a validated History schedule. To reach negative,
explicit zero and absent wire values, a disposable Go build overlay changes
only History's outgoing AddActivityTask timeout for the synthetic queue and
workflow prefixes. It leaves Matching, schedule validation, History timers
and task completion intact. The short control passes through unchanged.
Negative and short cases have real eight-second History timers. Zero and
absent cases retain a 90-second History timer. SQL checks distinguish a
missing expiry from an expiry equal to creation time.

The direct path waits for a poller before scheduling. A dropped expired
offer counts as a sync match in Go `pri_matcher.go`, although it never
starts in History. A deliberate failure on the zero case tests a separate
two-second retry. The queued path puts live work on either side of the
expired entries so deletion cannot pass the first live task. It checks
the bytes and task IDs across replacement, then verifies drained SQL,
durable acknowledgement and a final empty poll after restart.

## Handler audit

The 44 methods of the pinned service have Rust implementations.
`UpdateFairnessState` intentionally returns an empty response in both.
The Go AddWorkflowTask and AddActivityTask handlers record
`syncmatch_latency` when the partition returns syncMatched. Rust defined
the timer but did not emit it. The fix records it in the shared dispatch
path on successful claims, including forwarded claims and drops. Offers
that spool instead do not count. Timing starts at engine entry in Rust,
so the handler's request decoding is excluded.

Go also increments `respond_query_failed` when a query result has no
registered receiver. It increments `respond_nexus_failed` for a missing
receiver on either a completion or a failure. Rust returned NotFound but
omitted these operation-specific counters. The corrected handlers count
failed result lookups and retain the original errors. The comparison
uses fresh unregistered IDs, exercising the same lookup as an expired
receiver without relying on cancellation timing.

## Runs

[Activity comparison 53154863080](https://github.com/auenkr/temporal-rs/actions/runs/53154863080)
passed at `3cfd7392ff1140f8bdec5453d439dd8b626614a0`. Each pairing
recorded five direct claims, including the claimed negative timeout and
the successful retry. The four persisted additions left the count at five.
Across four pairings, all 12 schedule-to-start timeouts occurred at
8001–8002 ms. Failure through retry completion took 2008–2011 ms.
The first checkpoint was zero and the last was 100000, covering task ID 4.
The lease can advance the acknowledgement beyond the last allocation.

[Final run 53157530182](https://github.com/auenkr/temporal-rs/actions/runs/53157530182)
passed at `d0bdea28a6742656ee4eb7dfa9a34db3bceb6335` after the formatting
correction from [53157266984](https://github.com/auenkr/temporal-rs/actions/runs/53157266984).
Go → Go, Go → Rust, Rust → Go and Rust → Rust each rejected all three
unregistered results with NotFound and counted each exactly once.
All 32 workflows completed. There were 24 activity receipts including four
intentional retries and 12 schedule-to-start timeouts without starts.
Negative offers never reached workers. The short direct task succeeded
and its queued counterpart timed out. Explicit zero and absent tasks
succeeded on both paths. The elapsed timeout range was 8001–8002 ms and
failure through retry completion took 2009–2012 ms. Every queue retained
its four rows byte-for-byte across replacement, advanced from ACK 0 to
100000, emptied both task stores and returned an empty restart poll.

This tests activity expiry on a single priority partition, once per
transition. It does not establish the same end-to-end cases for workflow
tasks, forwarded offers or the fair store. The synthetic timeout values
are internal Matching inputs, not public scheduling API guarantees.
