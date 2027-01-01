# Scoped Worker migration watermark ownership

Batch 11 base `52050a59d6000f02494306739e541dd0c78eb695`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.

## Registration audit

Go service/worker/fx.go installs migration, deletion, restore and DLQ components among others. Its worker.go installs dedicated activities again on the default queue. Go migration/fx.go registers six classic workflows and three sharded workflows. The classic activity set has 13 names and the sharded set adds two more under the Sharded prefix. The [registry manifest](worker-global-registration.md) compares these and DLQ with injected providers. Rust Global::queues also composes gated restore, deletion metadata, visibility, scanners and parent close. Per-namespace batch, dummy and deployment registrations belong to Components. A full injected manifest does not establish service dependency coverage.

At this base the scoped migration builder provides counts, lists, namespace metadata, target metadata and a separately gated seed operation. The [watermark probe](worker-watermarks-live.md) used standalone registries. The local History reader was missing from the scoped Worker. It supplies the shard snapshot needed by the handover workflow before it waits for replication. This read has no target writes or remote provider dependency.

The new binding registers GetMaxReplicationTaskIDs and ShardedGetMaxReplicationTaskIDs on their respective dedicated queues and both on default-worker-tq. The queue validator checks all copies. TEMPORAL_WORKER_MIGRATION_WATERMARK_NAMESPACE must exactly match the isolated evals-migration- namespace with an existing count or list read binding. Missing groups, duplicate registration and mismatched scopes fail setup. Leaving the option unset preserves existing registrations. The namespace restricts dispatch. The History read itself is cluster-wide, so use only an isolated synthetic cluster.

## Verification

[Actions 53145812098](https://github.com/auenkr/temporal-rs/actions/runs/53145812098) passed on `002fd2bb810f52b82cff1d94094fd41db6fda06b`. [Artifact 18403479723](https://github.com/auenkr/temporal-rs/actions/runs/53145812098/artifacts/18403479723) contains the pin, revision, SDK namespace overlay, logs and applied formatting patch. The temporary workflow was restored at `85d6d5b6f8f8960110fbf34544efa52c5f453126`. The focused Rust selection reported 16 passed and two ignored.

For each of Go and Rust History, fresh PostgreSQL schemas, Go Matching and Go Frontend stayed in place. A single local cluster enabled global namespace support. The Go overlay selects the disposable SDK namespace. The Rust server used worker-batch without migration mocks. Each phase stopped the previous Worker, verified process exit, queued all four routes while offline and verified scheduled state before starting the next owner. Go, Rust and Go processed four activities each. All 24 completions had linked schedule/start/completion events, expected identity, attempt one and exact JSON matching direct History reads before and after the phase. Shards 1–4 each reported 1048575. Rust Worker PIDs were 30792 with Go History and 31102 with Rust History.

To repeat on Actions use the worker-global-live build and its SDK namespace overlay. Copy migration_watermark_owner_test.go into evals/cmd/evals before building live.test, then run bash scripts/migration-watermark-owner.sh from evals. The tested launch commit contains the exact runner configuration.

These were idle shard snapshots. Changing watermarks, in-flight interruption, remote replication, scoped waits and mutation providers remain separate work. No shared polling, default activation or handover workflow was added.
