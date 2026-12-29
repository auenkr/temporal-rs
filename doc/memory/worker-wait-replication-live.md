# WaitReplication with single-cluster History

Follow-up to [the recording fixture](worker-wait-replication.md) on
`d4f7f8a6d`. The pinned Go revision is
`6f1263af4e13f70502187053004d4680d582e043`. No runtime edits.

Go shard ContextImpl.GetReplicationStatus skips names missing from cluster
metadata. Rust shard cluster_status filters the configured names too.
The string `evals-absent` is solely a status filter. No endpoint is
registered. A single-cluster read cannot supply an acknowledgement for
this name, so the live comparison covers the retryable failure paths.

The driver starts pinned Go Frontend and Matching plus either Go or Rust
History, verifies all three executables, and uses fresh PostgreSQL schemas
for each configuration. The enabled case uses a runner-local single-cluster
template. The disabled case uses the ordinary configuration. Both readers
dispatch in process through their respective activity registries. Go uses
the pinned common/rpc.Dial client with its service-error interceptor. Rust
uses a tonic client. The only probe RPC goes to loopback History.

For each registered name on default and its dedicated queue, check the
requested cluster, system/preemptable caller metadata, exactly one read,
no heartbeat, and retryable application failure type and message. Go queue
labels come from pinned source. Matching does not route these dispatches.
A SELECT-only role checks executions, current_executions, replication_tasks
and replication_tasks_dlq in read-only sessions before and after each
provider. Counts are point-in-time checks. Service initialization and shard
ownership use writable storage.

No stock Worker, SDK polling, remote replication, namespace handover or
deletion runs. Live success after lag and heartbeat transport remain
unverified. The separate recording fixture exercises lag transitions and
heartbeat observation without a remote. The shared driver retains the
earlier watermark test entry point. Only the new wait selector runs here.

## Evidence

[Actions 52526026596](https://github.com/auenkr/temporal-rs/actions/runs/52526026596)
passed on `ee6d1043e03fc5afb0b9bc0b71f8f496fead8e1d` after runner formatting.
Artifact 18147945233 contains the traces, logs, direct reads, revision, pin
and formatting patch applied in the follow-up. All 48 dispatches matched
across both providers, both History implementations and four routes.

| Case | Dispatches | Retryable result |
|---|---:|---|
| Four shards, absent cluster | 16 | Empty application type, first missing progress on shard 1 |
| Five requested, four present | 16 | Empty application type, count mismatch before checking progress |
| Global namespaces disabled | 16 | Unavailable with the pinned disabled-cluster message |

The enabled reads returned no remote progress and a stable maximum of
1048575 on each of four shards. Disabled direct reads remained Unavailable.
All twelve SQL snapshots showed zero rows in each checked table.
