# Restore while the standby stays excluded

Manual worker-restore-live.yml path `peer-exclusion` builds on 30a0f7b08. [Actions 52619971664](https://github.com/auenkr/temporal-rs/actions/runs/52619971664/job/162831703630) passed at e84edeb16 against pinned Go 6f1263af4e13f70502187053004d4680d582e043. [Artifact 18187842107](https://github.com/auenkr/temporal-rs/actions/runs/52619971664/artifacts/18187842107) retains SQL activity snapshots, raw receiver and lifecycle logs, and disposable patches. Earlier run 52618309097 failed a fixture comparison of Admin cluster descriptors to strings. The corrected check requires exactly one descriptor named active.

Each arm seeded the same three executions on both PostgreSQL stores. After both Frontends acknowledged the first refresh, Operator refused to disconnect the referenced cluster. UpdateNamespace removed standby from the replica set while leaving the process and endpoint available. Both Admin records showed one replica and the same running restore. A fresh persisted heartbeat after removal retained schedule 5, attempt one, owner, start time, one processed of three and the exact 170-byte token. Only then did the fixture release the second page.

Both Workers finished on the first activity attempt with three processed and zero skipped. The disposable Go Frontend logs RESTORE_REQUEST at handler entry and RESTORE_RECEIVED on success. The test compares both multisets independently by namespace, workflow, run and minimum config version. Active saw three requests and three successes. Standby saw only the pre-removal transport-2 request and success. Neither later execution reached standby, even as a rejected call.

* Go restore b6b5f977-6dda-4e19-95e7-013ca652d271 passed in 61.11 seconds.
* Rust restore 8f50974e-d67a-48cb-98d6-6f4fc850c0ac passed in 60.65 seconds.

At the final read both arms showed active COMPLETED at version 3 with close time. The excluded standby retained RUNNING at removal version 2 without close time. That stale copy does not indicate an active retry. Both records listed only active.

Go uses scoped registration. Rust uses normal startup with explicit replica discovery. The original Operator job stays parked. Stock guards and runtime code are unchanged. This covers settled removal between pages. It leaves rejoining after completion, long-term convergence, and removal during an outstanding RPC untested.
