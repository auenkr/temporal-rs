# History replication status, scoped Worker providers and manual canaries

The candidate `wip/dec29-combined-watermarks` starts at `145cf76476de3fd521091c59344fe04162fa7b14`, which passed [full CI](https://github.com/auenkr/temporal-rs/actions/runs/52518447440). The following picks retain their source-branch evidence.

## Combined validation

[Checks](https://github.com/auenkr/temporal-rs/actions/runs/52532100787/job/162527966381) passed on `adf5dfe786133954aa26080f63d97e5661d03d44`. The log confirms both route tests, both scope rejection tests and cancellation during lag. The two live reads and heartbeat transport were ignored by the ordinary test runner. They require the separate disposable workflows below.

[PostgreSQL evaluations](https://github.com/auenkr/temporal-rs/actions/runs/52532100787/job/162539284546) passed rendered configurations, the all-Go baseline, individual and combined swaps, unported service and production guards, and all eight isolated Worker comparisons. [Artifact 18154149877](https://github.com/auenkr/temporal-rs/actions/runs/52532100787/artifacts/18154149877) retains the output. Matching acceptance, Matching coverage and timing audit were skipped. The manual canary suite was outside this run.

## Matching follow-up for the next candidate only

The separate branch `wip/dec29-combined-matching` starts at the frozen revision. The Matching owner verified [arrival during shutdown](https://github.com/auenkr/temporal-rs/actions/runs/52531244831) separately. Commit `eb20fc446` takes only dispatch.rs from `4962ed0a0`. It ends poll registration after selection and before recording the task start in History. Commit `77ce69525` takes only eager.rs from `835f49249` to retain each queue's first backlog priority within a batch. See [the owner's eager comparison](https://github.com/auenkr/temporal-rs/actions/runs/52539857772).

Commit `6e5c15197` takes the net comparisons from `a53f9a826..1fee6889c` under evals, doc/memory and .github/workflows separately. It preserves independent History sidecar edits in evals/cmd/evals/main.go and eight manual workflows. The Worker and SDK follow-up `cf1f2520d` builds on that branch. Neither follow-up was part of this run.

## Included changes

1. `84b397955` takes `3f0bf906d` once. History GetReplicationStatus returns Unavailable when global namespaces are disabled, before the status lookup. The [paired checks](https://github.com/auenkr/temporal-rs/actions/runs/52521830289) exercised both disabled controls and 16 provider and History combinations on idle shards.
2. `06267b768` takes the Worker, comparison and evidence changes from `1bed5fa70..7d982c3fc`. The shared migration module adds only wait_replication and watermarks. Count and list bindings remain intact. The test-dispatch feature and registry helper come from `0ad5f0557` and are enabled through a Worker development dependency. Five comparison workflows retain manual dispatch only.
3. `66aeb1f34` includes the documentation baseline `91ec31a0e` and the net manual suite through `693d6e813`. The [consolidation](https://github.com/auenkr/temporal-rs/actions/runs/52529460368) checked 30 workflows, 22 retained archives and 54 SDK replays. The [31st workflow](https://github.com/auenkr/temporal-rs/actions/runs/52530420321/job/162522130257) compared 250 activities at width 25 on both stacks, with 1,505 events each. See the [manual suite inventory](sdk-canary-manual-candidate.md) for individual limits.

## Boundaries

[WaitReplication](worker-wait-replication-live.md) used single-cluster History for missing remote status. The [heartbeat comparison](worker-wait-heartbeat.md) used real heartbeat transport with simulated replication progress. Neither establishes live cross-cluster replication. No startup binding, new production polling, Matching registration or WaitHandover change is included. The earlier batch failures and failed offline timer producer remain recorded. Manual suite results are independent of full CI.
