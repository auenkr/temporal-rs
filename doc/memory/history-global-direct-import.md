# Dedicated global History import evidence

Base `2c81a2736`; use the ordinary TestHistoryImport invocation, not the
interrupted probe. Each matrix job measures SECOND in two distinct windows:
active 7234 after owner restart (second stage and commit), passive 8234
after namespace propagation and first delivery (second batch and three
suppression deliveries). Exclude readiness retries, public calls, other
owners and cold reads. Preserve cold import and passive SQL/blob checks.

`global-direct/<method>/target.json` binds the build, pinned Go, binaries,
exact service arguments, PIDs and unique History listener inode before and
after. Standby Go groups worker/matching and, only for Go, History. Each
`calls.jsonl` requires exact method, peer, OK and empty message for every
row. Pair only successful jobs at this revision. These are not HANDOFF,
PEERS or SYNC rows; no historical matrix credit. Actions verification pending.
