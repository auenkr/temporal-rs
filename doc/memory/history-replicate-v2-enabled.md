# Direct ReplicateEventsV2 with global namespaces enabled

The isolated `t3/history-replicate-v2-enabled` workflow calls namespace-smoke
with the replication_poll fixture from 52044497341. Its existing poll-sender
matrix label is remapped **only for this caller** to receiver before startup:
active is pinned Go 6f1263af, standby is Go or Rust History with Go peers.
Native streams are blocked, retries and XDC redirection disabled for delivery.
This branch starts at 027c447c, not the pending disabled-global guard.

Check the direct 8234 missing-namespace InvalidArgument and exact message.
Deliver each of twelve source tasks twice, requiring OK and empty responses.
After each delivery decode the standby history_node tree selected by database
mutable state, compare every event to the Go batch and require next ID 3.
Replay must preserve the branch, node IDs, transaction IDs, bytes and database
mutable state. The original active/standby local history comparison still runs.
No import calls, engine changes, failover or divergent-branch claims. Actions
results pending; the earlier poll run only varied the sender.
