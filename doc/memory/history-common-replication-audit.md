# Common History candidate: replication provenance and duplicate effects

Both existing Actions dispatches passed on attempt 1 at `wip/m6-seven`
`04467fbd5665f69ae740c43f29a7543a1bc8bb6a`, Go submodule
`6f1263af4e13f70502187053004d4680d582e043`. M6 owns aggregate counts.
These are supplemental direct fixtures, not additions to the strict unary
inventory. Neither run generated the isolated paired listener-proof bundle
from another revision. No new dispatch or cross-SHA artifact substitution.

## ReplicateWorkflowState: job log, not an uploaded artifact

`history-replicate-state.yml` run `52182908102`, paired job `161364347155`,
has **zero** uploaded artifacts. The job log records the pinned checkout,
ordered JSON calls and persisted reads. The workflow checks both manifests
for four distinct service PIDs and expected executable paths, with only
History changing on separate PostgreSQL databases. Both manifest checks
printed `true`. `historyConn` disables retries and checks the gRPC peer
`127.0.0.1:7234`. There is no retained PID-to-socket inode proof here.

Ordered per-owner calls, excluding the auxiliary mutable-state reads:

| Calls | Input | Required result |
| --- | --- | --- |
| 1 | Running | Internal: `Replicate non completed workflow state is not supported.` |
| 2–3 | Missing run | Internal: `Unknown cluster name: fixture with given cluster information map: {false 0    0 map[] false 0}.` Both follow-up reads were NotFound. |
| 4 | Malformed run | InvalidArgument: `RunId is not valid UUID.` |
| 5 | Invalid branch index | Internal: `version histories index is out of range.` |
| 6 | Empty history | Internal: `version history is empty.` |
| 7–10 | Legacy mismatch, then matching branch, twice | Aborted: `Failed to sync workflow state due to version history mismatch`, then OK. Each mismatch required exactly one matching `RetryReplicationFailure`. The legacy queue override did not apply. |
| 11–12 | Newer closed snapshot and repeat | OK twice. Both database reads showed `replicated-closed-queue`, next event 10, unchanged version histories, execution state and CHASM root relative to the closed run. |
| 13–14 | Older snapshot twice | Aborted twice with exactly one matching `SyncStateFailure` each. The newer queue survived; the unrelated workflow's database state remained protobuf-equal. |

The stale message is `apply snapshot encountered stale snapshot. local transition history: [transition_count:L], source transition history: [transition_count:S]`.
Go logged L/S = 7/6, Rust 6/5. Each matched its own expected transitions;
the messages were **not byte-identical across owners**. Both successful
reads retained the lane's own L. This tests logical replay effects, not
absence of physical rewrites: the fixture does not compare DB record versions
for snapshot reapplication or all fields after stale rejection.

## ReapplyEvents: one mutation per owner lifetime

`history-direct-reapply.yml` run `52182905125` uploads each job's tee'd
`reapply.trace` (seven-day retention). Artifact metadata matches the SHA
above; observations below come from the corresponding job logs and fixture.

| Original → successor | Job | Artifact | History PIDs | Actions archive SHA-256 |
| --- | --- | --- | --- | --- |
| Go → Go | 161364337380 | 18005222855 | 15518 → 15662 | `ceeb0690ea08a6b97e4ac73ea1b0416e99e3b3453ae48f2d4282a30c8fe9d98f` |
| Rust → Go | 161364337151 | 18006415232 | 24449 → 24628 | `fbd438549b897029d2e9268680c66a9b2765a03afa5c8355eb3177cb6b92c48a` |

The workflow asserts the Go pin. Each phase checks `/proc/<pid>/exe` for
Frontend, isolated active History and Go peers, logs service arguments and
requires direct peer `127.0.0.1:7234` without retries. **Only phase 0**
compares Go with Rust. Both phase 1 processes are fresh Go owners.

Each phase sends batches of sizes 1, 1, 2, 1. Missing workflow gives
`NotFound` with `workflow not found for ID: <generated UUID>` in the logs;
the fixture checks the code, not exact message equality. Local version 1,
two copies of remote version 2 event 6, then a warm retry all return OK
with an empty response. The source run and request ID stay fixed per job.

| Phase | Shard range | Signal counts after each call | DB record versions |
| --- | --- | --- | --- |
| Original | 1 | 0, 0, 1, 1 | 2, 2, 3, 3 |
| Go takeover | 2 | 1, 1, 2, 2 | 3, 3, 4, 4 |

Both jobs followed that sequence. Every read joined the current execution,
checked next event = 3 + signal count, pending workflow task 2, zero
`signals_requested_sets` rows, and full version-1 signal attributes at
consecutive event IDs. The duplicate in a batch and the warm retry added
no extra mutation. The successor first read the persisted signal unchanged,
then **added a second signal on redelivery**. This matches pinned Go's
owner-local deduplication, not durable exactly-once behavior across restart.
