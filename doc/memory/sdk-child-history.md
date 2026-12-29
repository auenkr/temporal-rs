# Child cancellation after live History replacement

[Actions run 52524920598, job 162503450280](https://github.com/auenkr/temporal-rs/actions/runs/52524920598/job/162503450280) passed at `bc68b5fb2d9d4e6e365d984de4831e0f55e33e72` on [static cancellation](sdk-child-cancel.md) base `a783f4f91`. The [manual workflow](../../.github/workflows/temporal-sdk-child-history.yml) uses public Go SDK v1.51.0, Go pin `6f1263af4e13f70502187053004d4680d582e043`, Rust History and disposable PostgreSQL 17.5. Each arm switched only History once against its existing databases, with Go Frontend, Matching and system Worker process manifests fixed.

| Workflow | Go → Rust run | Rust → Go run |
| --- | --- | --- |
| Parent | 01a2c1e2-a2dd-7699-a3f5-14d890fc3b8e | 2099207d-1646-42a4-b6b4-1129528c9b8f |
| Context | 01a2c1e2-a31b-7c39-999e-05ca61212939 | 7248c732-5a4f-475c-95d3-73845d524ff9 |
| External | 01a2c1e2-a337-7cd4-b1fa-93bad626ca7d | 93f14c83-0621-46f9-ba3c-63edca08ebd6 |
| Activity | 01a2c1e2-a352-7b54-9e4d-865d6725defd | 5251922e-39c2-4f73-8150-32e142f8deef |
| Control | 01a2c1e2-a2f7-7773-b683-30d8a6e0fdf0 | 4321f132-1be9-4a8c-b133-30302f21ae33 |

The [checkpoint](../../evals/cmd/sdk-canary/child_checkpoint.go) waited for all four child readiness signals and their acknowledgments. Before and after replacement, parent queries matched pending child IDs and open visibility. Public histories were unchanged at 40 parent events and nine per child. SQL matched both snapshots for all five runs, including branch, shard, next event ID, current pointers and history digest.

Only then did the driver signal the parent with its run ID. Context, external and activity-issued cancellation each caused exactly one request and one canceled child close. Each parent observed three typed child cancellation errors while remaining live. The fourth child stayed pending until explicitly released and returned control-survived. Both parents completed at 82 events and each child at 14 in this run. All ten SDK replays passed. Closed SQL matched every public event, preserved the open prefixes and identities, and matched current and visibility rows. Twenty open samples rejected five invalid snapshots each, plus ten closed stale-pointer rejections across the two arms.

[Artifact 18146343307](https://github.com/auenkr/temporal-rs/actions/runs/52524920598/artifacts/18146343307) has seven-day retention and SHA-256 `d21028e2d61cc0e88ac74cb2bb958192d8ece71c4de91f9c2bfa5bf59916f001`. The application worker remained live. This covers graceful replacement after readiness and before cancellation. It excludes crashes, lost replies, parent termination and replacement during a cancellation request. Visibility was sampled separately from execution SQL. No service changes were needed.
