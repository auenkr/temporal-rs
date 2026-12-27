# History consolidation on the pinned Go listener

Use `history_handoff`, one iteration, Go Frontend, Matching and Worker, and Rust History. The control runs all Go. Keep the direct port 7234 probes inside the fixed-owner window before `reread`. The later Go takeover in the task administration probe verifies the saved page token separately. `history_trace=true` selects the peer harness for `all` or `scheduler_public_trace`, or the dedicated direct comparison for `nexus_standalone`. The scheduler trace is a different service on the same listener. A matching unsupported status for Nexus cancellation is error parity only.

The History windows changed the location of the Matching trace variable in the eval driver. Frontend overlay run 52034975311 failed on the old two-line anchor. Only the one-line anchor repair from 372724ce3 is included here. M5 verified its reporting branch in 52035869762.

## Fork control

Global restore 52033184035 on 984748389 passed 27 of 28 jobs. In job 160884292154 the third `fork-receiver` trial failed polling for the competing task before stopping Frontend or creating competing branches. In artifact 17947025951, `standby-peers.log` shows Go Matching starting queue `smoke-e75542a3-b513-4684-b004-7f21da7190f4` at 01:21:27.975 UTC and stopping it for `NamespaceStateChange` at 01:21:28.061. Go Frontend logged a canceled Matching poll at 01:21:28.062 with a 64.9998 second initial timeout. Rust History logged a canceled workflow transfer in the same millisecond. Frontend shutdown started at 01:21:28.065. The final CLI error follows cleanup. Earlier ownership rejections were not the failing assertion.

Pinned Go Matching `onNamespaceStateChange` removes loaded partitions on a namespace state tag change and stops them asynchronously. A History failover observation does not establish that Matching has finished processing that transition. `global_restore=true` and `history_case=fork_control` select the original `fork-go` and `fork-receiver` jobs. Each runs three trials with the same 65-second poll budget, exact task and prefix checks, retained losing branch and winning history. No cancellation retry or ownership change.

Three fresh paired control runs on `c12978e2d` passed first attempt (52037743238, 52037746127, 52037748870). Observed canceled polls were 0/9 all-Go and 0/9 Rust receiver trials. Including the initial 984748389 trial series gives 0/12 Go and 1/12 Rust receiver. The controls did not reproduce the cancellation on Go and cannot establish equal incidence. Keep the unmodified poll.
