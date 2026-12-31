# An uncommitted resize can overtake a newer write

The [receipt experiment](worker-controller-resize-identity.md) covers a lost
reply after commit. This follow-up uses the same fake provider and drops the
first delivery of `miss-7` and `miss-2` before receipt lookup or mutation.
The Worker receives the same retryable `ambiguous resize` error in both
experiments. The test checks the unchanged capacity and pending second attempt
before replacing the Worker.

On the replacement, an independent `eval-resize-newer` workflow writes four
through the same `UpdateWorkerSetSize` activity and provider. The observer
waits for that workflow to close and checks four. After the retry changes
capacity, a second independent run restores four. Only then does the observer
signal the original driver to issue a fresh resize to the same target. The
signal and status reads establish the order for the test. The provider has
no access to that coordination. The activity labels and attempt select the
fault only. Every delivered request uses the same receipt logic.

## What the metadata establishes

The pinned Go provider's `activity.GetInfo` and the scoped Rust activity's
`ctx.info` identify an operation across a Worker change. Each intervening run
reuses the same workflow ID and activity ID `write`. The distinct run IDs
keep those receipts separate. The old driver's `later-7` and `later-2` are
legitimate writes even though the driver run predates the intervening runs.
Rejecting the whole older run would suppress them too.

Attempts count deliveries for one activity. A retry may be necessary if no
other write intervened. History event numbers are local to one run, activity
IDs are caller supplied, and run IDs identify executions. None represents a
shared revision of the target. The [Rust activity adapter](../../rust/crates/temporal-workflow/src/worker/activity.rs)
also exposes scheduled and started times. A retry can start after the newer
write. Schedule time describes when work was requested and offers no atomic
ordering with another run's provider commit. The experiment does not use
clock comparisons or claim that timestamps always disagree with observed order.

A production fence would need one authoritative per-target revision assigned
when intent is established, with atomic rejection of older revisions at the
write boundary across all writers. Issuing a revision on first provider
arrival would give the delayed retry a fresh revision. The pinned ECS call
has no such check. The guard stays confined to the loopback eval. No AWS,
shared polling or runtime changes are involved.

## Focused evidence

[Actions 53047555059](https://github.com/auenkr/temporal-rs/actions/runs/53047555059)
passed on `afea9a2f1cea90c201513faf2c0c98531805ce55` from `b63af829e`.
Use `deployment-provider.yml`, `controller_lifecycle=validation` and
`public_delete=false`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53047555059/artifacts/18364810613)
contains `rust-go/resize-guard.tsv`, `resize-unseen.pb`, `resize-writer-1.pb`
through `resize-writer-4.pb`, the three control histories and `provider.log`.
The driver run was `01a2ce39-8bfe-71a3-b1de-77da5e0fa9a3`.

| Replacement | Dropped attempt one | Retry after writer | Fresh activity after next writer |
| --- | --- | --- | --- |
| Rust to pinned Go | 2 stayed 2 | `miss-7` changed 4 to 7 | `later-7` changed 4 to 7 |
| Go to fresh Rust | 7 stayed 7 | `miss-2` changed 4 to 2 | `later-2` changed 4 to 2 |

The committed-reply-loss control retained four on both retries. The Go SDK
replayed all eight resize histories. Rust handled activities in this probe.
[First run 53046182609](https://github.com/auenkr/temporal-rs/actions/runs/53046182609)
caught a replay mismatch when the fixture selected the writer by workflow ID.
Using the recorded `EvalResizeWriter` workflow type reproduced the `write`
command during offline replay and preserved the existing driver histories.
