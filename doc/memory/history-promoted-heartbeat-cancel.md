# Cancel a promoted standalone retry during backoff

Base `216278e96` picked up attempt two. This case cancels the scheduled
retry before pickup. The earlier worker-cancellation test instead asked a
running worker to acknowledge cancellation. Pinned Go
`6f1263af4e13f70502187053004d4680d582e043` immediately closes scheduled
activities in `handleCancellationRequested`. Rust now does the same, using
the requester's identity and JSON-encoded reason, retaining LastAttempt and
dropping pending logical dispatch. Running attempts still await the worker.

`52159496430` exposed an overly strict whole-dump replay assumption on Go.
The corrected comparison separates execution version, node metadata and
decoded activity data, and reads again between replay and the timer. Run
`52161289744` passed both directions at `fab16e6e6` including formatting.
Times UTC on 2026-12-27:

| Standby swap | Job | Canceled | Dispatch due | No token through |
|---|---|---|---|---|
| Go → Rust | 161294589022 | 19:50:24.204 | 19:50:34.095 | 19:50:46.177 |
| Rust → Go | 161294589130 | 19:48:05.921 | 19:48:15.861 | 19:48:27.925 |

Both retained heartbeat two, the previous heartbeat timeout, count/stamp
2 and started stamp 1. Public next dispatch and retry interval were absent.
The exact Canceled failure, unspecified retry state and close time survived
same-ID replay and the dispatch deadline. Neither receiver delivered a
worker token through 12 seconds past due. This is not an enqueue count.

Physical difference: same-ID replay on Go changed only root metadata and
advanced record 6→7. Rust deduplicated without a write (6→6). Neither
changed any node data. From replay through the observation window all raw
nodes and record versions were stable on both sides. No physical replay
parity, reverse replication or cancellation racing actual pickup is claimed.
