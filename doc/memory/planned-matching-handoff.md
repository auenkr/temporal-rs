# Planned Matching replacement for multi-session workers

This procedure applies to isolated, quiesced workflow-task cohorts with an exhaustive list of run IDs and unique worker instance keys. The [interrupted drain observations](frontend-registration-members.md) explain why an accepted ShutdownWorker and elapsed heartbeat TTL cannot establish completion. Drain progress lives in Matching. History can retain a session binding with no sticky schedule-to-start timer after heartbeat removal.

## Before stopping the owner

1. Quiesce producers and retire polling for the affected key. Prevent key reuse. Retain the namespace, normal queue, sticky queue, worker identity, original instance key and complete serialized ShutdownWorker including its final multi-session heartbeat. Record every affected workflow ID and run ID. Stop if the inventory is incomplete.
2. Submit the shutdown to the current owner through Frontend. Keep Matching running. A successful reply acknowledges submission. A lost reply leaves the outcome unknown.
3. Check the following together twice on the same owner, without polling queues or sending heartbeats. Treat missing rows, unexpected errors, ownership changes and ambiguous results as unknown. Keep the owner running until confirmed.
   - Each saved current execution still matches its exact run in SQL. Its decoded execution info has no session state and an empty sticky queue. The fixture also checks the expected running state and signal count.
   - DescribeWorker for that namespace and instance key returns NotFound.
   - Matching DescribeTaskQueuePartition for the original normal queue and sticky key returns FailedPrecondition with `partition was not loaded` for both workflow and activity. Use OnlyIfLoaded and the unversioned selection. Describing without OnlyIfLoaded can itself load a partition.
4. Gracefully stop and reap the old owner before starting its replacement. Recheck release and verify ordinary queue delivery using a fresh identity. The eval compares both public histories and persisted completion for each saved run. Each has one signal, two workflow task starts (original session then unbound), two task completions and one workflow completion.

## Interrupted drain or missing reply

Keep the old identity retired. Reconcile the manifest first. A replacement may report both partitions unloaded and the heartbeat absent while SQL still shows bound runs. If bindings remain and the original key is provably exclusive to the retired worker, explicitly resubmit its saved shutdown through the live Frontend to the sole current owner. Repeat the readiness checks before proceeding. If the request is unavailable, identity reuse is possible, or readiness remains unknown, halt the handoff and investigate. Do not synthesize a shutdown from a new worker's metadata.

A repeated shutdown can start another empty drain. Wait for it to unload. The fixture deliberately duplicates replay, then repeats it with two other live keys, one on the original normal queue and one on a separate queue. It requires their heartbeats, loaded partitions and persisted bindings to survive until their own shutdown. Never recycle the original sticky name. Pinned Go History in `service/history/api/unbindsession/api.go` matches worker queue by name and cannot distinguish a later incarnation with that name.

## Reproduction

Use only disposable Actions runners. After building both servers, the Go SQL tool and eval binary, initialize fresh temporal_business_ids and temporal_visibility_business_ids stores with the existing eval setup. From evals/ run `bash scripts/planned-matching-handoff.sh control`, `go` or `rust` in separate jobs. The argument selects Go → Go → Go, Go → Rust → Go or Rust → Go → Rust Matching. The first swap follows confirmed drain. The return swap deliberately interrupts a second drain after the proxy captures a successful shutdown and sends Unavailable to its caller. The script uses config/session-loss.yaml with one unbind per second to expose partial progress. Use the driver below for exact environment and build steps.

These observations cover pinned Go History, unversioned multi-session workflow tasks and sequential owners. The activity partition is checked for unload without an activity backlog. This is a fixture-specific read-only predicate over stable inputs. It provides no atomic cluster-wide barrier. It cannot discover unlisted work, protect reused keys, certify single-session workers or establish safety for concurrent owners. No automatic replay, production access, schema change or server default change is involved.

## Evidence

[Actions 53187520563](https://github.com/auenkr/temporal-rs/actions/runs/53187520563) passed all six jobs on MySQL 8.4 and PostgreSQL 17.5. The [isolated driver](https://github.com/auenkr/temporal-rs/blob/1c60bddc4353cf2253f2bffa5b4346fbe11f33b8/.github/workflows/persistence.yml) checked out 9d02863cd3e1b73b2aee4b1478a928e84d5e2430 with Go 6f1263af4e13f70502187053004d4680d582e043. Each job completed eight planned runs after replacement. Every interrupted return swap showed 15 of 16 bindings still present with zero loaded sticky partitions and no heartbeat. Explicit replay and duplicate submission recovered all 16 runs. Both fresh controls retained their two bindings each through stale replay. All 168 runs across the matrix passed history and SQL completion checks. These observed counts are fixture results, not a timing threshold.
