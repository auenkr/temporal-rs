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

A repeated shutdown can start another empty drain. Wait for it to unload. The fixture deliberately duplicates replay, then repeats it with two other live keys, one on the original normal queue and one on a separate queue. It requires their heartbeats, loaded partitions and persisted bindings to survive until their own shutdown. Never recycle the original sticky name. Pinned Go History in `service/history/api/unbindsession/api.go` matches worker queue by name and cannot distinguish a later incarnation with that name. Rust History compares the same name in `rust/crates/temporal-history/src/engine/session.rs`.

## Reproduction

Use only disposable Actions runners. After building both servers, the Go SQL tool and eval binary, initialize fresh temporal_business_ids and temporal_visibility_business_ids stores with the existing eval setup. From evals/ run `bash scripts/planned-matching-handoff.sh control`, `go` or `rust` in separate jobs. An optional second argument, `go` (default) or `rust`, fixes the History implementation. The first argument selects Go → Go → Go, Go → Rust → Go or Rust → Go → Rust Matching. The first swap follows confirmed drain. The return swap deliberately interrupts a second drain after the proxy captures a successful shutdown and sends Unavailable to its caller. The script uses config/session-loss.yaml with one unbind per second to expose partial progress. Use the driver below for exact environment and build steps.

These observations cover fixed Go or Rust History, unversioned multi-session workflow tasks and sequential owners. The activity partition is checked for unload without an activity backlog. This is a fixture-specific read-only predicate over stable inputs. It provides no atomic cluster-wide barrier. It cannot discover unlisted work, protect reused keys, certify single-session workers or establish safety for concurrent owners. No automatic replay, production access, schema change or server default change is involved.

## Evidence

[Actions 53187520563](https://github.com/auenkr/temporal-rs/actions/runs/53187520563) passed all six jobs on MySQL 8.4 and PostgreSQL 17.5. The [isolated driver](https://github.com/auenkr/temporal-rs/blob/1c60bddc4353cf2253f2bffa5b4346fbe11f33b8/.github/workflows/persistence.yml) checked out 9d02863cd3e1b73b2aee4b1478a928e84d5e2430 with Go 6f1263af4e13f70502187053004d4680d582e043. Each job completed eight planned runs after replacement. Every interrupted return swap showed 15 of 16 bindings still present with zero loaded sticky partitions and no heartbeat. Explicit replay and duplicate submission recovered all 16 runs. Both fresh controls retained their two bindings each through stale replay. All 168 runs across the matrix passed history and SQL completion checks. These observed counts are fixture results, not a timing threshold.

## Evidence required before readiness or replay

The operator must supply and maintain an exhaustive inventory for the quiesced cohort. Preserve the expected count and exact workflow/run pairs independently of the list being checked, the original shutdown including the final heartbeat, and a lifetime allocation record for both the instance key and sticky name. Keep the generation retired and prevent reassignment throughout the check and submission. The worker display identity and normal queue may stay the same. Assign a fresh instance key and fresh sticky name for every new generation.

The eval owns the only producer. It snapshots the start receipts at preparation, checks them against its requested cohort size, and retains the original request and allocation counts in memory across Matching swaps. It uses the same fresh UUID for the instance key and sticky name. One allocation record therefore covers both. The completeness assertion comes from fixture isolation. An operator with separate names must establish exclusivity for each independently. A lost ledger or an unknown previous allocation is a stop condition.

The public API cannot establish completeness, key allocation history or a fence against concurrent reuse. DescribeWorker only reports a current registration. Neither a missing heartbeat nor an empty partition rules out outstanding bindings. The SQL comparison verifies listed runs only. It cannot detect a run omitted from both the reference receipts and the candidate manifest. The partition RPC is internal. No public atomic check-and-submit operation protects this sequence.

The eval rejects incomplete evidence before it evaluates readiness. Explicit replay rechecks the ledger and saved request, reads the expected SQL state and requires no registration for the retired key. A caller must still choose to submit. Duplicate and stale submissions against already released runs are deliberate test controls only. Reused keys are simulated by conflicting allocation evidence without ever starting a second worker under the retired key.

## Refusal and same-name results

[Actions 53189320354](https://github.com/auenkr/temporal-rs/actions/runs/53189320354) passed all six jobs: MySQL 8.4 and PostgreSQL 17.5, each with the Go-only control, Go → Rust → Go and Rust → Go → Rust Matching. The [driver](https://github.com/auenkr/temporal-rs/blob/bb013aef93f7e75131b3270dbbf5207488c9e339/.github/workflows/persistence.yml) at bb013aef93f7e75131b3270dbbf5207488c9e339 checked out a67343a024c15e388f9eb25f2cb6f817928996c6 and Go 6f1263af4e13f70502187053004d4680d582e043. It also passed gofmt on the four handoff files and go vet on the eval command.

Every job refused these cases while 15 of 16 bindings remained, then logged `sends=0`:

| Case | Refused as |
| --- | --- |
| Inventory not declared complete | incomplete inventory |
| Run missing from the manifest | incomplete inventory |
| Run listed under the wrong workflow ID | incomplete inventory |
| Key with no allocation record | ambiguous generation |
| Key allocated twice | ambiguous generation |
| Saved shutdown with a changed sticky name | ambiguous generation |

The first five are refused by both the readiness read and replay. The sixth checks replay only, because the manifest itself is valid and only the saved bytes differ. The zero comes from a counting callback in place of the RPC. Permitted replay uses the same guard with the real ShutdownWorker callback, and each job then recovered all 16 runs through it.

After the lost reply, each job explicitly replayed the saved request through both Frontend selections. It then started a replacement with the same display identity and normal queue but a fresh key and sticky name, plus a control on a separate queue. Two stale replays of the retired request left both groups registered, loaded and bound until their own shutdowns. In the Go-only control both selections use the Go Frontend. Each job checked 28 runs, 168 in total.

## Integration on main and Rust History

Branch `wip/jan02-planned-handoff-main` starts at main fa7070bd3f97ced96f928823a72f8f578e4e369f and changes only evals/ and doc/. Main had already squashed Frontend through c49224d9a, so merging the original branch conflicted in frontend-registration-members.md and workflow_signal_mixed.go. Using c49224d9a as the three-way base removed both conflicts. The original history remains at a17d35aeb on `t3/frontend-and-matching-handoff-safeguards` and is not an ancestor.

| Commit | Content | Batch 16 |
| --- | --- | --- |
| bbe1c0e724bea06c0d47055ca52bc797967911ca | c49224d9a:e45d74fa5 | Skip, already present as a857b82f1 |
| 0f101784ba9e78409e23f75a7031839d1f324e27 | e45d74fa5:a17d35aeb | Apply |
| c1f4abcd1929a1578e414770eb89a1f7b0e73707 | Go or Rust History selection | Apply |
| Branch tip | This evidence, documentation only | Apply |

Integrate `bbe1c0e72..wip/jan02-planned-handoff-main` on a base that contains batch 16. On main without batch 16, take the whole branch. A trial three-way merge of the incremental range onto batch 16 candidate 0172717ce was clean, but that merged tree has not been executed.

[Actions 53192671967](https://github.com/auenkr/temporal-rs/actions/runs/53192671967) passed the build job and all 12 handoff jobs on c1f4abcd1929a1578e414770eb89a1f7b0e73707 with Go 6f1263af4e13f70502187053004d4680d582e043. The [driver](https://github.com/auenkr/temporal-rs/blob/1e63225b2df83672e80c0752baf2e785a9acfd4a/.github/workflows/persistence.yml) at 1e63225b2df83672e80c0752baf2e785a9acfd4a built the binaries once, with gofmt, go vet and registration checks, and shared them by artifact. The matrix is MySQL 8.4 and PostgreSQL 17.5, by Go-only Matching control, Go → Rust → Go and Rust → Go → Rust, by Go and Rust History.

Results were the same in all 12 jobs: six refusals with `sends=0`, 15 of 16 bindings stranded after the interrupted return swap, all 16 recovered by explicit replay, and both fresh controls unaffected by stale replay. Each job checked 28 runs, 336 in total, of which 168 used Rust History. The fixture verified the History executable and unchanged PID before and after each scenario.

Remaining gaps: the guard lives in the eval and is not a server feature or operator tool. Allocation counts and the completeness flag are fixture inputs. Actual key reuse, concurrent owners, abrupt sticky retirement, Cassandra and single-session workers are not covered by this matrix. History replacement, versioned workers and activity backlogs are covered separately in [replacing History during an interrupted Matching handoff](planned-handoff-history.md), which also shows when a stranded drain does not recover without replay.
