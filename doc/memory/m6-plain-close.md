# A plain completion can stall the next reset on the same shard

Use `global_restore=true plain_close_gap=true` in namespace-smoke. This
reproduces the ordering suspected from [the earlier artifact](m6-history-combined.md).
The original logs did not include the conflicting workflow ID. The controlled
case pins the forwarded five-event workflow and the later reset to shard 1.
It holds the real task start (event 3) until failback from version 2 to 11,
then delivers task completion and workflow completion (4 and 5) without any
marker. A later reset must replicate its termination in full, including
event 7. Both peers must agree on the winner and the stream must acknowledge
past that later task.

Test-only `e8485cb5` run 51905153180 passed with both Go receivers. Go/Go
job 160477442831 advanced past reset 1048640 to 1048641. Both Rust receivers
failed within the unchanged 90-second history check. Go sender job
160477442798 repeatedly delivered task 1048638 (4..5) and reset 1048667.
Rust sender job 160477442779 repeatedly sent start 1048633 after the fork.
The new owner had committed termination. The original owner was missing it
and no recovery was observed before teardown.

`e2bb0f09` permits the two-event closing batch in both the retained-branch
reader and receiver. It still checks task links, terminal type, version,
positive task IDs, contiguous IDs, absence of successors and the matching
failover failure. A marker is optional. Interleaved external commands and
unrelated branches remain unsupported. The test compares both current
histories in full and both durable branch tips, not all losing event bytes.

Run 51907635625 passed on all four reverse pairings. Each kept winner
`3@2,5@11` and retained `5@2` and observed the exact reset termination.

| Sender to receiver | Job | Held start | Reset | Wire ack |
| --- | --- | --- | --- | --- |
| Go to Go | 160485331498 | 1048604 | 1048650 | 1048651 |
| Go to Rust | 160485331417 | 1048653 | 1048688 | 1048690 |
| Rust to Go | 160485331635 | 1048667 | 1048702 | 1048704 |
| Rust to Rust | 160485331004 | 1048604 | 1048639 | 1048641 |
