# Live system Worker replacement with a restarted coordinator

[Focused run 52877928359](https://github.com/auenkr/temporal-rs/actions/runs/52877928359/job/163699250186)
passed the attribution experiment at `1fa19af59212696b69d26cb88781fe515fd16cd5`
above `ed6d5d944`. **Both public batch counts still fail the strict gate.**
Run `worker-recovery.yml` without inputs after registration. The temporary
branch trigger was removed and the runner's single gofmt whitespace change
was applied to the fixture after the run.

| System Worker PIDs | Coordinator PIDs | Attempt | Public successes / errors | Verified credits | Control |
| --- | --- | ---: | ---: | ---: | ---: |
| Go 26792 to Rust 26999 | 26940 to 26992 | 2 | 10 / 0 | 11 | 0 |
| Rust 27367 to Go 27565 | 27503 to 27558 | 2 | 10 / 0 | 11 | 0 |

The [fixture](../../evals/worker/testdata/worker_recovery_test.go) uses fresh
databases per direction. Go Frontend, History and Matching stay up. The
first coordinator persists eleven exact visibility pairs as workflow input,
starts a real query batch at one operation per second and uses a namespace
page cap of two. A [Frontend overlay](../../evals/worker/testdata/recovery_gate.go)
holds the fourth and subsequent batch calls before forwarding. The harness
checks the first three calls against membership order and winning IDs. It
requires a first-page heartbeat with two successes, no errors, estimate 11
and a nonempty cursor, plus eight remaining visible pairs. It saves two
credit signals, kills and reaps the system Worker and kills the coordinator.

Before starting the replacement Worker, a fresh coordinator reads the ledger
from workflow history and checks the same pending batch heartbeat and eight
remaining pairs. The missing third pair was `w08` in both namespaces. It
adds that credit only after checking its winning request ID. The replacement
Worker finishes the original job. Each target and the excluded control has
one request and one canceled close. The coordinator checks all eleven winners
and reads back eleven distinct in-manifest credit signals. The harness stays
alive to supervise processes. Gate files synchronize the interruption and
are not the recovery manifest. The fixture makes no direct SQL reads.

## Limits

The [service evidence](worker-batch-query-ledger.md) requires privileged
`AdminService.DescribeMutableState` access and retained database mutable
state. The fixture fails on RPC errors or absent or mismatched winning IDs.
It assumes unique trusted IDs. Same identity and reason alone are insufficient.
The excluded control has a distinct verified winner and cannot earn credit.
Ordinary Worker authorization, deleted or rebuilt state, concurrent membership
changes, large manifests and crashes during credit writes remain unproven.
The ledger is external to the batch result. The [strict count](worker-batch-count-parity.md)
remains 11 required versus 10 reported. No runtime or gate changes were made.
