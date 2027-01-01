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
