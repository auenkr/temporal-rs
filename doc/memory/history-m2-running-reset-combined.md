# M2 running reset and termination replay

Base `e0b262cf6`. Use the combined delta once. It includes the running
reset behavior from `3226fdda1` / `ce6f879d5`, termination through
`2debe1454` and three evaluation cases from `36957f7cd`. M2 already
arms retryable heartbeat timers and chains timeout failures. Preserve its
read-only retry dispatch, passive renewal, timer versus worker stamp checks
and non-eager takeover selection. Do not pick the older Rust stack again.

The isolated caller selects 40 running reset cases, eight termination
replays and 12 two-attempt heartbeat cases. Each group uses four History
owner pairs. Termination checks root-only transitions 3→4 and 6→7, followed
by exact row stability. The ordinary two-attempt case checks persisted
backoff, duplicate timer handling, replacement stamps and timeout cause.
Exclude the branch caller on integration. These groups do not exercise
passive promotion or non-eager takeover.
