# History consolidation on the pinned Go listener

Use `history_handoff`, one iteration, Go Frontend, Matching and Worker, and Rust History. The control runs all Go. Keep the direct port 7234 probes inside the fixed-owner window before `reread`. The later Go takeover in the task administration probe verifies the saved page token separately. `history_trace=true` selects the peer harness for `all` or `scheduler_public_trace`, or the dedicated direct comparison for `nexus_standalone`. The scheduler trace is a different service on the same listener. A matching unsupported status for Nexus cancellation is error parity only.

The History windows changed the location of the Matching trace variable in the eval driver. Frontend overlay run 52034975311 failed on the old two-line anchor. Only the one-line anchor repair from 372724ce3 is included here. M5 verified its reporting branch in 52035869762.

## Fork control

Global restore 52033184035 on 984748389 passed 27 of 28 jobs. In job 160884292154 the third `fork-receiver` trial failed polling for the competing task before stopping Frontend or creating competing branches. In artifact 17947025951, `standby-peers.log` shows Go Matching starting queue `smoke-e75542a3-b513-4684-b004-7f21da7190f4` at 01:21:27.975 UTC and stopping it for `NamespaceStateChange` at 01:21:28.061. Go Frontend logged a canceled Matching poll at 01:21:28.062 with a 64.9998 second initial timeout. Rust History logged a canceled workflow transfer in the same millisecond. Frontend shutdown started at 01:21:28.065. The final CLI error follows cleanup. Earlier ownership rejections were not the failing assertion.

Pinned Go Matching `onNamespaceStateChange` removes loaded partitions on a namespace state tag change and stops them asynchronously. A History failover observation does not establish that Matching has finished processing that transition. `global_restore=true` and `history_case=fork_control` select the original `fork-go` and `fork-receiver` jobs. Each runs three trials with the same 65-second poll budget, exact task and prefix checks, retained losing branch and winning history. No cancellation retry or ownership change.

Three fresh paired control runs on `c12978e2d` passed first attempt (52037743238, 52037746127, 52037748870). Observed canceled polls were 0/9 all-Go and 0/9 Rust receiver trials. Including the initial 984748389 trial series gives 0/12 Go and 1/12 Rust receiver. The controls did not reproduce the cancellation on Go and cannot establish equal incidence. Keep the unmodified poll.

## Combined evidence on 19f61b497991b67de9d1454c45f2a411b585aa53

Actions formatting 52038727878 changed only the legacy DLQ Go and Rust sources and Rust replication helper. Baseline CI 52033187018 passed separately on 984748389. All results below use the combined commit unless specified.

| Comparison | Actions run | Evidence |
| --- | --- | --- |
| `history_handoff` | 52039074335 | Artifact 17947388326, 79 RPCs, 69 overrides, 10 defaults, 17 paired OK including V1 byte checks, time skipping, legacy DLQ, multi-operation and health. GetDLQReplicationMessages only matches the disabled-cluster rejection. |
| `history_unhealthy=true` | 52039078245 | Paired controlled unhealthy response |
| `all` with `history_trace` | 52039081217 | Artifact 17947673607, 14 paired successful methods, two also with exact errors. GetMutableState and GetWorkflowExecutionHistory overlap with the direct suite, giving 29 distinct successes across these two reports. |
| `scheduler_public_trace` | 52039084180 | Separate SchedulerService PatchSchedule trace, fixture-only feature |
| `nexus_standalone` | 52039087071 | StartNexusOperation paired success. CancelNexusOperation paired rejection only. CHASM cancellation is separate. |
| `callback_handoff` | 52039090041 | Terminal checkpoint 8200de11f included through ef8defd18 |
| `history_time` | 52039075186 | Direct calls and Frontend forwarding |
| `history_delete` | 52039075036 | Destructive comparisons isolated on disposable PostgreSQL |
| Archival cross-read | 52039075014 | Passed after intermediate 52038058411 failed only on updates.rs formatting |
| Archival restart | 52039075217 | All four owner combinations |
| History compatibility | 52039092868 | Passed |

Global 52039096050 first attempt passed 27/28. Job 160903384388 failed in `continue-sender-rust` at retry successor version 2. Artifact 17948917933 shows standby Go Matching stopped `smoke-0b20a10d-275a-46b9-bbb1-1539109c2889` partitions with `NamespaceStateChange` at 02:10:05.030–040 UTC. Go Frontend logged the canceled workflow poll at 02:10:05.036 with a 64.8101-second initial timeout. Subsequent stream shutdown logs do not explain that failure.

Isolated diagnostic `f2b6b84d2` passed both original `poll_control` 52042834498 and `poll_observed` 52042837568, four jobs each. Each includes `fork-go`, `fork-receiver`, `continue-go` and `continue-sender-rust`. The latter selector observes an Actions-only Go build overlay under the Matching partition lock after stale partitions are removed from the map. It waits for that specific namespace, version 2 and active state before the workload. It does not wait for asynchronous stop completion. Neither path changes the poll budget, retries cancellations, or weakens history checks. No cancellation occurred in these two runs, so this does not prove an implementation-specific difference or that the observation prevents every cancellation. The diagnostic is outside the combined commit.

CI 52039011835 passed the Rust and Go checks, service replacement comparisons and all eight isolated Worker comparisons. Global restore 52039096050 reached 28/28 on the same commit after the failed-only Actions rerun, including `continue-sender-rust` job 160920556224. All 13 combined workflows concluded successfully. The original cancellation remains a first-attempt failure. No in-process retry was added.
