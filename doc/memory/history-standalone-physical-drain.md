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

## Default spaced cross-owner follow-up

GitHub reported only “The operation was canceled” for 52181526847, with
no specific cause in the job annotation. No replacement was active. A single
new [Actions run 52183440366](https://github.com/auenkr/temporal-rs/actions/runs/52183440366)
passed at `b59a9e83a48b7f69d4ae822d5d4a1627d207bce3` on
`wip/m2-standalone-spaced-cross`, job 161366063240, artifact 18006166639.
Use `matching_cross_only: true` with `matching_drain: spaced-default` and
`history_standalone_lost_ack`. Build Rust before starting the Go fixture so
it can switch directly to Rust. Each fresh database runs exactly one switch
from its initial History owner. The four completed same-owner cases were
not repeated. This isolates each direction from prior queue and process state.

| History | Run | Stored partition and task ID pairs | Rows before, started, completed, rechecked |
| --- | --- | --- | --- |
| Go → Rust | `01a2b9bc-cd50-7f1c-80fc-0078477cfa2a` | (1, 1), (2, 1) | 2, 1, 0, 0 |
| Rust → Go | `89c23a53-0a08-42b6-9e99-6c8783825c0f` | (3, 1), (3, 2) | 2, 1, 0, 0 |

Both retained the default routing, unchanged GC settings, sequential public
polls and original bounds. Both passed the PID and binary checks, durable
replay checks, duplicate-token rejection, exact result and one committed
start and completion. The run verified exactly one direction marker per
trace. Combined with the four completed cases from 52181526847, all six
now have evidence across two runs. The cancellation remains recorded.
This covers observed shared and distinct partition placements without
claiming every routing outcome or future cleanup. For M2 the branch caller
is optional. The selection delta is in the reusable workflow and pending
swap scenario on top of `6855dfc25`.

## Matching replacement between public polls

The earlier spaced cross-owner fixture kept Matching alive. Commit `4f39afa501045ee9c960357d3a64da2f5162aec2` adds an opt-in receiver to that fixture. [Actions run 52185771330](https://github.com/auenkr/temporal-rs/actions/runs/52185771330) passed on default routing with pinned Go `6f1263af4e13f70502187053004d4680d582e043` and the existing lost-success overlay. Job `161373583048` restarted Go Matching and job `161373583341` replaced Go Matching with Rust. Each exercised Go to Rust and Rust to Go History on separate databases.

After the first public pickup and the existing 16-second interval, each case gracefully replaced Matching, verified the new PID and executable and checked that History, Frontend and Worker retained their PIDs. The second public poll had its own three-second deadline and returned no duplicate token. Completion with the first token preserved the exact result and the audit recorded one start and one completion at attempt one.

The independent SQL gate passed in all four cases. Two durable deliveries preceded pickup. One remained before replacement and the identical key and bytes survived replacement. Both completion and immediate recheck showed zero rows across `tasks` and `tasks_v2`. No extra drain poll was issued.

This samples one default routing draw per combination. It covers sequential polls with a Go sender and graceful replacement only. It does not establish crash behavior, concurrent polling, Rust-origin acknowledgement loss or every partition placement. No service change was indicated.

## Rust-origin lost acknowledgement under default routing

`30767cf692e3bb78eec983874ee47f42e77cd7a0` adds a disposable Rust Matching handler hook. It serializes original non-forwarded fixture adds, records the encoded request after engine success and returns Unavailable. The existing retry, stopped, replacement and release barriers remain in force. Go builds without the fault overlay. [52187376560](https://github.com/auenkr/temporal-rs/actions/runs/52187376560) failed twice before `.original`. Go History repeatedly logged `InvalidArgument` with `missing execution`. The pinned standalone sender supplies a component reference and omits execution. Rust rejected it before enqueue. The marker timeout alone would not identify that error.

Reused `d804f1980` as `69422dd88ce423031796bdd31dae639d9530d875`. Skip this pick if the component-only handler change is already integrated. [52188256641](https://github.com/auenkr/temporal-rs/actions/runs/52188256641) job `161381656894` passed Rust Matching restart with Go to Rust History (partition 0 twice) and Rust to Go History (3 then 2). Automatic Matching describe run `52188256603` passed separately.

Job `161381656621` failed before Go takeover. Go to Rust History had two priority rows on partition 3, IDs 1 and 2, still present 16 seconds after verified pickup. No second poll or completion ran there. Rust FIFO `ack_in_memory` advances only through an acknowledged prefix and `maybe_delete` checks the interval at acknowledgement. The trace lacks ack order and deletion state, so the cause of this count remains unresolved. This observation predates receiver startup and supplies no evidence of duplicate public delivery.

`3a39e432c3b363a374a378fb9d477b49fc4cccfa` moves the exact started and replaced count checks to the independent SQL step for replacement cases. Each snapshot still rejects new keys or changed bytes. [52189528635](https://github.com/auenkr/temporal-rs/actions/runs/52189528635) job `161385706784` ran only Rust to Go Matching. Go to Rust History drew partitions 3 then 2 and Rust to Go History drew 2 then 3. Both passed. The caller now selects Go as receiver. Select `matching_receiver: rust` for restart.

Across the four completed cases, two accepted rows became one before replacement, the same row survived replacement and zero remained at completion and recheck. Sequential public polls produced one attempt-one start, no duplicate token and one audited completion with the exact result. The three-second second poll, 16-second intervals and default routing were unchanged. The passing draws do not resolve partition 3 retention. M2 run `52188974243` independently passed bounded partition probes on its integrated base. Those probes do not measure Rust-origin physical cleanup.

The M2 manual caller retains both receiver jobs. Set `rust_matching_origin`
to true for Rust-origin acknowledgement loss. Its default remains Go.
The component-only dispatch handler already matched the source branch.
The four completed Rust-origin cases above come from separate source runs.
