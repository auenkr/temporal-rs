# Physical Matching rows after a lost standalone acknowledgement

Base `75321e829` verified public delivery and committed attempts. The separate
partition probes at `76919d66e` checked responses at partition entry points.
Neither asserted SQL cleanup. This extension uses the same lost-ack scenario,
only sequential public polls and no partition probes or cancellation changes.

[Actions 52179613725](https://github.com/auenkr/temporal-rs/actions/runs/52179613725)
passed at `0121546a33ebbd3dc8d53ca9deae497447e411a6` on
`wip/m2-standalone-physical-drain`. Each job ran Go → Go three times and
Rust → Rust, Rust → Go and Go → Rust once each. Go peers including Matching
were pinned at `6f1263af4e13f70502187053004d4680d582e043` with the existing
lost-success overlay. Both jobs required one public delivery, no second token
in the bounded poll, one committed start and completion, and the exact result.

| Job and matching_drain input | Before pickup | Before second poll | After completion | Final |
| --- | --- | --- | --- | --- |
| 161353676780 observe | 2 | unsampled | 2 | 2 after another 16s |
| 161353677064 spaced | 2 | 1 | 0 | 0 on immediate recheck |

The counts held for every case in each job. Read `tasks` and `tasks_v2`
for the unique queue and compare remaining rows to both original physical
keys and payload bytes. Observed rows used the priority store. The observe
mode leaves routing and poll timing unchanged. It measures retention and
rejects unexpected rows without requiring retention. Spaced mode requires
the 2 → 1 → 0 progression. It uses one read and write partition and waits
16s before each of the same two polls, retaining the 25s and 3s poll bounds.
No extra polls, SQL deletes, Matching restarts or GC setting changes.

In pinned `go/service/matching/pri_task_reader.go`, completeTask calls
maybeGCLocked after acknowledgement. The 15s task deletion interval gates
that check. Elapsed time alone does not schedule a deletion. Persisted rows
therefore do not establish duplicate public delivery. The spaced case changes
both routing and timing and cannot isolate their individual effects. It does
not prove default multi-partition drain, fair-store behavior, indefinite
retention or absence of later delivery.

M2 can take the two scenario files and reusable `history-delete.yml` delta
from `75321e829..0121546a3` including the helper rename. Omit the branch caller
and use `matching_drain: observe` or `spaced` with `history_standalone_lost_ack`.
The default leaves existing runs unchanged. Initial run 52179568076 failed
before evidence collection due to a helper name collision.

## Spaced public polls with default routing

`wip/m2-standalone-default-spaced` at `06574cd43c183da80f390c00498beaab7d6fadb7`
adds `matching_drain: spaced-default` in reusable `history-delete.yml`.
Only the workflow changes. Use the existing spaced harness unmodified with
no partition overrides. Pinned Go `6f1263af4` defaults to four read and four
write partitions for these queues. The default-routing workflow checks that
matrix.yaml has neither override. Both spaced configurations use 16s before
each of two sequential logical public polls with 25s and 3s bounds. No
concurrent polls, direct partition probes or GC setting changes.

[Actions 52181526847](https://github.com/auenkr/temporal-rs/actions/runs/52181526847)
job 161359920097 was **canceled** during Rust → Go after the first durable
row. Go → Rust was never reached. No rerun was dispatched. The logs show
four completed cases with two distinct priority queue keys each, one
remaining before poll two, zero after completion and zero on recheck.
Each recorded one committed start and completion, verified the exact result
and observed no second token. Partition suffixes from the two SQL keys were
3/1, 2/3 and 3/2 for Go → Go, and 1/3 for Rust → Rust. They describe stored
rows, not the poll route.

Compare the same four directions/iterations in prior run 52179613725.
Job 161353677064 (one partition, spaced) also drained 2 → 1 → 0. Job
161353676780 (default routing, original polling timing) retained both rows
16s after completion. Spacing was sufficient to observe cleanup without
forcing one partition in these four cases. These samples do not establish
reliable drain for all placements, either cross-owner direction under
spaced default routing, or a passing overall run. The branch caller is
for evidence only. No production or pending partition changes.
