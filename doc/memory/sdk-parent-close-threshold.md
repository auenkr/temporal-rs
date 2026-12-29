# Eleven pending children across History replacement

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` enables the processor by default. Its History transfer executor checks the pending count against the namespace setting `history.parentClosePolicyThreshold` (default 10, inclusive) before filtering abandon. Rust [close_children](../../rust/crates/temporal-history/src/engine/child.rs) follows that order. The [earlier nine and ten tests](parent-close-policy.md) established the boundary. The [four-child case](sdk-parent-close-history.md) verified direct History enforcement. This test deliberately leaves only three actionable children among eleven pending ones.

[Paired run 52530823545, job 162523542767](https://github.com/auenkr/temporal-rs/actions/runs/52530823545/job/162523542767) passed on `9e3e6c34e8e03c25ccda878f49864da1be48208d` from base `0777115fa`. Each arm used the public Go SDK v1.51.0 and a fresh PostgreSQL 17.5 instance of the canary databases. The Go Frontend, Matching and system Worker processes stayed fixed during one graceful History replacement. No service activation, dynamic configuration, or Rust Worker guard changed.

| History | Parent run | Processor run | Parent events open → closed |
| --- | --- | --- | --- |
| Go → Rust | 01a2c202-c689-78e4-aefe-b673be19d8df | d0e8d40c-4030-4a2b-b533-4b314971c79a | 91 → 96 |
| Rust → Go | d400d134-26c5-472e-afd2-f35cb0258d7f | bdb0d9f5-1130-4aa0-8f9d-919f51784b7e | 103 → 108 |

All eleven pending policy rows matched the public links before and after each swap. Both parents completed normally. Each arm recorded one 12-event processor history in temporal-system. The [SQL verifier](../../evals/cmd/check-canary-sql/processor.go) decoded the signal and scheduled activity payloads. Each contained the exact parent and the same three child identities, namespaces and policies. Each processor completed one activity and closed. Both default and explicit termination recorded the processor identity, as did request-cancel. All eight abandoned children remained running until individually released and completed successfully.

All 24 application histories replayed and matched SQL. The 48 open samples rejected five mutations apiece, and the two closed ledgers rejected 24 stale pointers in total. [Retained comparison 52532177097](https://github.com/auenkr/temporal-rs/actions/runs/52532177097) checked the archive digest and found identical non-workflow-task event-type sequences. The parents had 20 and 24 completed workflow tasks respectively. The difference was already present before replacement. Event counts are observations, not timing guarantees.

The [final workflow](../../.github/workflows/temporal-sdk-policy-threshold.yml) is manual-only. Its launcher accepts the eleven-child setting only in the policy handoff mode. Initial YAML failure 52529250128 started no jobs. Run 52529326743 stopped before replacement when the 97-event parent exceeded the prior 64-batch open checker cap. Only the eleven-child parent now permits up to the smaller of 128 batches and the public event count, with one overflow row. Exact event equality remains required.

[Artifact 18149605705](https://github.com/auenkr/temporal-rs/actions/runs/52530823545/artifacts/18149605705) has seven-day retention and SHA-256 `565ddba18fc5fb9343591afd83f15c063012035ba44e9ed02a1cdb9feffecc5c`. Processor checks use read-only SQL on the runner. This covers local dispatch with a Go system Worker. Rust processor execution, remote forwarding, all-abandon batches and failure injection are outside this comparison.
