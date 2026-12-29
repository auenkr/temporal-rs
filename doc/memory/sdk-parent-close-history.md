# Automatic parent-close enforcement after History replacement

The [Worker comparison](parent-close-policy.md) isolates processor handoff with automatic enforcement disabled by abandon. The [SDK cancellation case](sdk-child-history.md) keeps the parent alive. The missing case was normal parent completion after replacing History while children with different automatic policies were still open.

[Actions run 52526816778, job 162509871462](https://github.com/auenkr/temporal-rs/actions/runs/52526816778/job/162509871462) passed on `4f1e5207a4a6548cdff13fcd044c61e8a72c8c4d` based on `e715388cb`. The [manual workflow](../../.github/workflows/temporal-sdk-policy-history.yml) uses official Go SDK v1.51.0, Go server pin `6f1263af4e13f70502187053004d4680d582e043` and disposable PostgreSQL 17.5. Each arm changed only History once and retained the same database and Go Frontend, Matching and system Worker processes.

| Workflow | Go → Rust run | Rust → Go run | Final status and events |
| --- | --- | --- | --- |
| Parent | 01a2c1ef-a881-79ef-b028-34c3b0718f71 | eaa46f80-2f5d-48b8-beb1-0b69a4a6b569 | Completed, 45 |
| Default | 01a2c1ef-a8ae-719b-82ba-0a5682e32d0c | 806a085d-e190-4b7a-a495-89a4d23ec9d0 | Terminated, 10 |
| Terminate | 01a2c1ef-a8e8-7439-b189-b62d9fb7005a | 27b0bb2d-91de-4d91-bd7f-bf573896a03a | Terminated, 10 |
| Request cancel | 01a2c1ef-a91a-723b-a3e6-c96e25bc5f39 | ad52f83a-f591-42a7-9165-aec3fd755b25 | Canceled, 14 |
| Abandon | 01a2c1ef-a94d-7d10-b5ea-eb5aca525f23 | c459cb3d-6e69-4bc4-bd83-fe4ec6b92ec3 | Completed after release, 14 |

All four children signaled readiness. The parent query, pending child list and open visibility agreed before and after replacement. The [SQL check](../../evals/cmd/check-canary-sql/policy.go) decoded all four child_execution_info_maps rows at both checkpoints in each direction. It matched the stored policies, initiation and start links, workflow IDs and run IDs to public history. The omitted SDK option resolved to terminate in both arms.

The [parent](../../evals/cmd/sdk-canary/parent_policy.go) completed without issuing external cancellation. Both terminations carried reason `by parent close policy` and identity `history-service`. The single cancellation request identified History and the original parent run. After those three closes, the abandoned child was still running and returned `survived-parent` on release.

All ten closed histories replayed and matched SQL, including open prefixes, current pointers and visibility. Twenty open snapshots rejected five mutations each and ten stale closed pointers were rejected. [Artifact 18147302064](https://github.com/auenkr/temporal-rs/actions/runs/52526816778/artifacts/18147302064) has seven-day retention and SHA-256 `ac2101e9d3d510f178dc25830f550b0d4035c11f48f705246113c7b2b5df9848`.

This four-child case stays below the default ten-child processor threshold. It covers a graceful swap before normal parent completion. It excludes worker batching, changing child runs, namespace failover, crash recovery and races during close. No server changes were required.
