# Namespace handover V1 and V2

Base `35ab343ca`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
The explicit `migration::handover::register` function adds
`namespace-handover` and `namespace-handover-v2` to a private registry.
The comparison attaches no live dependencies. In particular, no real
namespace state or active cluster is changed. There is no default start.

## Protocol

V2 rejects a positive workflow run timeout before V1 input validation.
Both require Namespace and RemoteCluster. Lag seconds clamp to 5 through
120, and handover timeout seconds cap at 30. Metadata supplies the shard
count. WaitReplication also receives the per-shard task IDs, task lag and
the allowed lag duration in nanoseconds. The fixture includes task ID
9007199254740993 to detect a lossy floating-point conversion.

After catchup, the current version registers cleanup before the HANDOVER
write. The worker waits for drain with one attempt, switches the active
cluster only after successful drain and resets to NORMAL in a disconnected
context with no explicit retry policy. A reset error wins only when there
was no earlier error. Lifecycle telemetry does not replace the outcome.

## Probe boundaries

The Go worker polls a loopback fake service only for workflow tasks. The
overlay synthesizes activity results, failures and cancellation. Rust
processes each captured task from scratch. Both SDKs replay the closed
Go histories. The comparison decodes JSON activity inputs, checks encoding
metadata, and compares the remaining scheduling attributes directly.
For TemporalChangeVersion the newest change must match in position zero.
Earlier entries come from a Go map, so compare those as a sorted list.

No live failover, replication traffic, persistence recovery or retries
are exercised. The fixture uses current version markers. Compatibility
with historical marker-free handovers needs separate evidence.

## Evidence

[Actions 52264617650](https://github.com/auenkr/temporal-rs/actions/runs/52264617650)
at `63d3a13e1056168551793f94bdd0c7b764b60ce8`, job 161626515254,
artifact 18038130768, passed 24 Go/Rust replay pairs, 285 ordered
command comparisons on 177 cold tasks and focused Clippy. The follow-up
contains formatting, these notes and exact per-version count gates
derived from the retained Rust log.

| Version | Scenarios | Cold tasks | Commands |
|---|---:|---:|---:|
| V1 | 12 | 93 | 150 |
| V2 | 12 | 84 | 135 |

Both versions rejected missing namespace and remote cluster. A positive
run timeout succeeded on V1 and returned InvalidTimeout on V2. Low and
high settings exercised the lag bounds and drain timeout cap. A failed
catchup never entered handover. Both a failed HANDOVER write and workflow
cancellation while it was outstanding scheduled a NORMAL reset. Drain
failure survived a second failure during reset. An active-cluster failure
still reset, and a reset failure after a successful switch surfaced as the
primary failure. Failed lifecycle emissions did not change success.

This completes isolated mock coverage of all nine migration workflow
registration names across the family branches. It does not establish a
single combined nine-workflow run. None are enabled on shared queues.
