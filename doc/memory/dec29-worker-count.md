# Combined History and Worker migration counts

Branch `wip/dec29-8fbc44` starts at `b3834b9249ad59cf534f377427ba26c92755c3d0`. Its merge base with `829fde410` is `829fde410306469907d35842b378ab774cb44dd5`. Integrate this branch as a unit. For a first-parent replay take merge `b40a4d786` with mainline 1, then `b2ba02def`, `365bfca3d` and `9e99000d2` together.

- The merge brings in `981a6084c`. Its grouped heartbeat reporter supersedes the base's single reporter. The two conflicting files match the Worker tip exactly. Keep one group across the complete queue list and the per-queue shutdown snapshots. The lease owner confirmed that `281db8dc8` is redundant.
- `b2ba02def` applies `31f88466f` for the isolated deployment and restore fixtures. The following commit selects this branch for dispatch verification.
- The two count commits add an optional provider and its payload codec import. No History implementation, default activation or deletion provider changed.

## Scope

Build with worker-batch. The global Worker requires an explicit TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE of the form evals-migration- followed by a nonempty ASCII alphanumeric or hyphen suffix. TEMPORAL_WORKER_MIGRATION_COUNTS=1 opts into just CountWorkflow and ShardedCountWorkflow on the two dedicated activity queues and the default compatibility queue. The count provider cannot coexist with full migration bindings. It registers no migration workflows, replication operations or mutation activities.

The provider decodes one protobuf request, rejects local and cross-namespace calls and forwards the query through the server's existing Frontend client with a preemptable caller. It returns the Go WorkflowCount JSON field. This purposely restricts counts to the isolated Worker's own namespace. General cross-namespace migration remains unsupported.

## Actions evidence

Both jobs passed on `9e99000d2817a19994d42afd54f7f3c334edce91` against Go `6f1263af4e13f70502187053004d4680d582e043`. The follow-up retains the exact Rust formatting emitted and compiled by the count job (blob prefixes 3253168 and 9765729).

- [Count swaps](https://github.com/auenkr/temporal-rs/actions/runs/52446983193/job/162243501084), artifact 18114227291. Seven global tests passed. All 16 masks passed with isolated PostgreSQL databases. Bits 1, 2, 4 and 8 select Rust Matching, History, Frontend and Worker respectively. Each fresh cluster verified four process executables. A workflow-only SDK driver used a separate task queue. Go Worker served its disposable system namespace and Rust Worker used a fresh eval namespace. After visibility showed the seed workflow, both dedicated queues returned one match and both default routes returned zero for an absent ID. Histories confirmed the method, queue, worker identity, attempt one, linked completion and exact JSON for all 64 routes. All eight Rust Worker combinations rejected a different namespace with nonretryable InvalidArgument. These are fresh combinations, not replacements during an in-flight activity.
- [Isolated dispatch](https://github.com/auenkr/temporal-rs/actions/runs/52446983266/job/162243502126), artifact 18115410420. Eleven component/global tests and targeted Clippy passed. The same checksum-verified fixture binary ran deployment and restore sequentially. Four deployment startup cases, thirteen reads, four typed failures, 21 untouched tasks and six restore cases passed. The injected providers are mocks confined to the runner.

The initial `365bfca3d` runs 52445436111 and 52445436032 failed at compilation because count.rs lacked the temporal_workflow::value import. The same error affected automatically triggered runs 52445435987, 52445436034, 52445436051, 52445436075, 52445436081 and 52445436121. The corrected Worker jobs above passed. The unrelated History and Matching suites were not repeated on this branch.

## Mid-task Worker replacement

Follow-up branch `wip/dec29-8fbc44-count-handoff` starts at `0ebf0f7dd`. [Run 52450869262, job 162256379785](https://github.com/auenkr/temporal-rs/actions/runs/52450869262/job/162256379785) passed on `bdbb7d3c1f3152787354799be0b42334ac7c5d12`. The [count-handoff artifact](https://github.com/auenkr/temporal-rs/actions/runs/52450869262/artifacts/18116815241) contains the logs for each case. The earlier run 52450391207 on `d6699d70d` stopped during Go compilation because require.NoFile was unavailable. The corrected test requires os.ErrNotExist.

| History | Worker direction | Classic PIDs | Sharded PIDs |
| --- | --- | --- | --- |
| Go | Go → Rust | 28258 → 28425 | 28631 → 28818 |
| Go | Rust → Go | 29020 → 29179 | 29406 → 29570 |
| Rust | Go → Rust | 29774 → 29956 | 30160 → 30329 |
| Rust | Rust → Go | 30555 → 30719 | 30940 → 31109 |

Each case used separate disposable PostgreSQL databases. A Go Frontend overlay held the first matching reply after visibility returned one record. Describe showed attempt 1 started under the expected owner. The test killed and reaped only that Worker and waited for History to report the same activity scheduled for attempt 2 with a start-to-close timeout. No retry read had occurred. Only then did the replacement start. The three other service PIDs stayed fixed. The retry repeated the same namespace and query, returned one record and completed once with the expected JSON. History retained one schedule and the linked attempt 2 start and completion. The namespace stayed registered under the original ID.

The pinned Go Worker's dedicated migration pollers normally use temporal-system. An Actions-only overlay points just those pollers to the fresh evals-migration UUID namespace using the existing SDK factory. Go activity logic and the Rust binary are unmodified. The test keeps Go Frontend and Matching fixed. It covers the two dedicated count queues and a lost reply to a read-only request. It does not establish safe retries for writes, default-queue takeover or production namespace switching. The fresh 16-combination suite was not repeated.

## Rust Frontend and Matching handoffs

[Run 52452355849, job 162261300325](https://github.com/auenkr/temporal-rs/actions/runs/52452355849/job/162261300325) passed at `c56cc8cec35640209b3a64685e9446ea2bc1befb`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/52452355849/artifacts/18117195885) contains per-case logs indexed by Frontend, Matching, History, original Worker and queue variant. This run explicitly excluded Go Frontend with Go Matching, already covered by 52450869262.

| Frontend | Matching | Unique handoffs passed |
| --- | --- | ---: |
| Rust | Go | 8 |
| Go | Rust | 8 |
| Rust | Rust | 8 |

Each pair covered Go and Rust History, both Worker replacement directions and both dedicated migration count queues. All 24 cases logged a held first read, a different replacement PID, two reads and one completion. The three non-Worker service PIDs stayed fixed. The same workflow run and activity survived the crash through a persisted start-to-close timeout and a successful second attempt. The namespace retained its ID and registered state.

The Actions checkout inserts rust/evals/count_handoff_gate.rs into Rust Frontend immediately after the visibility manager returns. The hook holds only the armed query in the selected disposable namespace, as does the Go Frontend hook. No production source or default configuration changed. No interoperability failure was observed across the 32 cases from both runs. These results cover read-only activity retries with the described test hooks, not a single execution of the underlying read or replacement of Frontend, Matching or History during a task.
