# Stock Worker gaps and migration watermarks

This inventory compares Rust base `1bed5fa70` with Go
`6f1263af4e13f70502187053004d4680d582e043`. The earlier
[source inventory](https://github.com/auenkr/temporal-rs/actions/runs/52476407312)
includes the external Worker Controller. The [startup negatives](https://github.com/auenkr/temporal-rs/actions/runs/52476177183)
apply to that earlier candidate. This branch leaves startup unchanged.

## Why the shared queue stays closed

Matching assigns a task by queue and task kind before SDK dispatch looks up
the registered name. A partial worker can therefore claim a task it cannot
execute. Keep the feature and selector gates in temporal-server's
`services/worker.rs`, the `evals-` guard in `Global::isolated`, the narrower
provider guards and the batch exclusion of system namespaces. Namespace
replication alone supplies no SDK pollers.

| Pinned owner under go/service/worker | Remaining work before stock interoperability |
|---|---|
| service.go and worker.go | Verify system namespace metadata, host identity and per-host global manager lifetime independently of per-namespace allocation. Propagate startup failures and test ownership, draining and retries with outstanding work. Listener readiness and lease turnover alone cannot establish task dispatch. |
| migration/fx.go | Compose all six default workflows, three sharded workflows and their local and remote dependencies. Preserve default compatibility copies of the 13 classic and 15 prefixed activities. Separate sharded workflow/local polling from dedicated activity polling. Scoped metadata, target lookup, catch-up, counts, lists on combined revision bffe90552 and the reads below do not supply replication and handover waits, namespace and cluster updates, generation, verification, user-data seeding, lifecycle emission or batch replication. |
| deletenamespace/fx.go | Compose the parent, reclaim and delete-executions workflows. Protected namespace, Nexus, refresh, lookup, visibility count and page bindings have scoped coverage. [Ensure retry evidence](worker-ensure-history-swap.md) covers a separate fixture. Verify removal, destructive execution paging, rate limits, cancellation and idempotent retries before binding the complete family on default and dedicated queues. |
| restorenamespace/fx.go | Normal startup has no restore provider. Supply refresh paging, progress and completion for RestoreNamespace beyond explicit isolated injection. |
| DLQ and parentclosepolicy | Retain default and dedicated DLQ routes. Verify preemptable activity ownership, optional processor lifecycle, concurrency, forwarding and drain under the per-host manager. |
| scanner/scanner.go | Preserve SQL task-queue versus non-SQL execution selection and individual history, build-ID and three schedule scan gates. Verify starter retries and store-specific repairs separately from inventory and dry runs. |
| pernamespaceworker.go and fx.go | Check allocation, dynamic eligibility and replay across namespaces. Preserve scheduler and batch aliases. Supply deployment and version dependencies and external Worker Controller instance, ValidateSpec and activities. |
| service.go namespace replication | Reconcile explicit opt-in with Go global namespace enablement. Verify ring ownership, cursor recovery, DLQ, lifecycle and user-data events separately from SDK migration. |

Next gate is an offline manifest comparison per queue and task kind, including
aliases and local activities. Require incomplete compositions to fail before
polling. Test each complete family with disposable cross-language turnover
and retries before considering a stock startup path.

## Selected read

`GetMaxReplicationTaskIDs` was listed in `COMMON` without a concrete reader.
It feeds handover and is shared by classic and sharded activities. Go
`migration/activities.go` reads History once without a cluster filter using
system/preemptable caller metadata. Empty results produce an empty map.
Later entries for a shard replace earlier values. Decimal keys sort as strings
in Go JSON, including shard 10 before 2.

`global::migration::watermarks::registries` constructs only the two names
in three isolated registries. It reuses the existing migration namespace
and dispatch checks. No startup path calls it. Keep the combined branch's
`Reads`, count and list modules and global wiring. The only existing source
line to add is `pub mod watermarks;` in global/migration.rs. The tests also
need the development-only test-dispatch wiring from `0ad5f0557`.

## Actions evidence

[Run 52517701924](https://github.com/auenkr/temporal-rs/actions/runs/52517701924)
passed on `d76d57f235c4a0f4bc853f6537c3fbdec1eb8549` after runner formatting.
Artifact 18143631725 contains the formatting patch applied in the follow-up,
source registration excerpts, pin and both traces. The worker-batch server
check, three isolation tests and both provider tests passed.

All 20 trace rows matched byte for byte. Both names on default and each
on its dedicated queue returned the same empty map, sparse values including
signed 64-bit maximum, duplicate shard 9 ending at 13, and retryable
Unavailable and NotFound application errors. Each dispatch made one
unfiltered call with caller fields `["system","preemptable",""]`. Rust
rejected four invalid namespaces, nine mutation lookups, two crossed
dedicated names and four invalid contexts or inputs without a History call.

Go uses SDK test activity registration with queue labels from pinned source
and re-encodes decoded results. Rust dispatches through its scoped registries
and checks the json/plain payload. Both use recording History implementations.
This establishes handler results and request metadata only. No Matching
polls, live replication, handover, stock startup or remote cluster access.
