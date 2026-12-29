# Live History replacement between parent and child signals

[Run 52521403882, job 162491485731](https://github.com/auenkr/temporal-rs/actions/runs/52521403882/job/162491485731) passed at `3691168abc3b110c0c98d098578d0df8a4007d9d` on [static signal chain](sdk-signal-chain.md) base `248aa560c`. The [manual workflow](../../.github/workflows/temporal-sdk-signal-history.yml) uses public Go SDK v1.51.0, pinned Go server `6f1263af4e13f70502187053004d4680d582e043`, Rust History and disposable PostgreSQL 17.5. Each arm replaced only History once on its existing database. Go Frontend, Matching and system Worker manifests stayed fixed.

| History | Parent run | Child run |
| --- | --- | --- |
| Go → Rust | 01a2c1cf-f4e8-70c1-bd84-6a59f9582391 | 01a2c1cf-f51c-7b7a-b2ea-9583bffc45f7 |
| Rust → Go | 8f9d7fce-76f1-4774-b4f9-9b0d91da0547 | a82f3f85-7f32-48aa-9ecb-21f01c2bbcd4 |

The activity signaled its parent, then blocked in the application process. The parent consumed the packet and started its child before waiting for the activity result. [Checkpoint checks](../../evals/cmd/sdk-canary/signal_checkpoint.go) on both sides confirmed the exact same open histories, running visibility, pending first activity attempt and child run. Parent queries returned `child-started` at 18 events and child queries returned `waiting-for-parent` at four. SQL next IDs stayed 19 and 5 with matching branch, identity, digest and current pointers.

After release the parent used the child handle and the child signaled the explicit parent run. The parent received exactly begin, from-activity, from-child and finish in order. The child received only to-child. Each direction passed the original structured echo, sender and acknowledgment checks, parent queries from ready to round-trip-complete, and both closed SDK replays. Final histories had 41 parent and 14 child events in each sample. SQL matched every event and open prefix plus closed current and visibility rows. Eight open snapshots rejected five mutations each and both closed pairs rejected five changed signal names each, totaling 50 controls.

[Artifact 18144118745](https://github.com/auenkr/temporal-rs/actions/runs/52521403882/artifacts/18144118745) retains public snapshots, process manifests, SQL proofs and histories for seven days. SHA-256 `1362daa19a90a1cf540e60775f6b720fa5911f4a6a3094e18b5aedf18cca9fd2`.

The SDK worker remained alive. This covers graceful replacement at a settled checkpoint with a held activity. It excludes crash recovery, lost acknowledgments and replacement during an external signal transfer. Visibility and execution SQL reads were separate. The static workflow was not rerun. Preserve other dedicated launcher modes and open SQL cases when integrating the isolated delta.
