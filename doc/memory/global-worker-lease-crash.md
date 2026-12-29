# Global Worker crash and replacement after persisted renewal

## Single-revision verification

[Actions 52460837422](https://github.com/auenkr/temporal-rs/actions/runs/52460837422)
passed all six jobs on attempt 1 at `ea66bd2aca66717f272b43bdf5f0ab0e27adcb83`.
Each time below is the delay in milliseconds from the persisted deadline
until the test observed an inactive root with zero logical timers, rounded
to the nearest millisecond. Both observations retain the 30-second bound.

| Killed → replacement | Result | Killed lease (ms) | Gracefully stopped replacement (ms) | Artifact |
|---|---|---:|---:|---|
| Go → Go | Pass | 60 | 51 | 18118763448 |
| Rust → Rust | Pass | 41 | 41 | 18119518604 |
| Go → Rust | Pass | 29 | 27 | 18119207804 |
| Rust → Go | Pass | 413 | 39 | 18119876835 |
| Go overlay → Rust | Pass | 43 | 39 | 18121005017 |
| Rust → Go overlay | Pass | 379 | 47 | 18119138054 |

Stock cross-language replacements change namespaces. Only the CI overlay
compares both languages within one dedicated namespace. The safeguards and
production code are unchanged.

[Earlier attempt 52458792305](https://github.com/auenkr/temporal-rs/actions/runs/52458792305)
passed five jobs. In Go → Go the parent-close queue reported at 05:48:45 UTC,
one tick before the other two queues. The observer marked it renewed at
05:49:45, then skipped its 05:50:45 snapshot. Exact readback after SIGKILL
failed. The corrected test waits for all three timestamps to fall within
five seconds of each other before reading the baseline. Only subsequent
beats count toward renewal. Per-queue 55–65 second recurrence, stable keys,
exact snapshot comparison and independent expiry checks remain in force.

## Earlier two-run evidence

Six cases passed across two disposable Actions runs. Frontend, Matching and
History stayed on stock Go `6f1263af4e13f70502187053004d4680d582e043`
with unchanged PIDs. Only the Worker process was killed and replaced.
Manual dispatch uses `peers=crash`. No startup matrix was repeated.

## Stock binaries

| Killed → replacement | Namespace behavior | Passing run | Artifact |
|---|---|---|---|
| Go → Go | temporal-system throughout | 52457113208 | 18116994266 |
| Rust → Rust | same evals-global UUID namespace | 52454935825 | 18117324588 |
| Go → Rust | temporal-system to evals-global | 52454935825 | 18117272566 |
| Rust → Go | evals-global to temporal-system | 52457113208 | 18118012185 |

## CI-only same-namespace comparison

The extra Go Worker binary uses a build overlay replacing the SDK system
client namespace in common/sdk/factory.go with `evals-global-crash` and
removing the unused primitives import. The fixture registers that namespace
before launching the first Worker. Both implementations use the same
namespace ID. The test verifies each executable by inode and service argv.
Rust still rejects system namespaces. This does not establish production
temporal-system takeover or transfer of workflow tasks.

| Killed → replacement | Passing run | Artifact |
|---|---|---|
| Go overlay → Rust | 52454935825 | 18117307604 |
| Rust → Go overlay | 52457113208 | 18118213140 |

## Observations and timing

After two automatic batches advanced the 90-second deadline by 55–65 seconds
in one persisted run, SIGKILL left the last three Running snapshots unchanged
on immediate DescribeWorker readback. The replacement had a new PID, group,
run and three fresh instance keys. Poll identities can repeat on the same
host. Cached records for the old PID were checked against the saved snapshots.
The replacement overlapped the old lease without extending its deadline.
The old root expired in place with no logical timers. Graceful stop of the
renewed replacement produced three ShuttingDown snapshots during the stop
interval and left its own deadline unchanged through expiry.

[First run](https://github.com/auenkr/temporal-rs/actions/runs/52454935825)
at `0b4387018` passed the three Rust replacements. All three Go replacements
failed the observation window. The Go replacement's first visible heartbeat
arrived about a minute after the crash. Waiting for its next beat before
checking old expiry put the observer past the deadline plus 30 seconds.
Those failures provide no timely expiry evidence. Fix `54922d3a9` samples
old expiry between beats while keeping the same 30-second bound.
[Focused run](https://github.com/auenkr/temporal-rs/actions/runs/52457113208)
at `101350888` ran only the three Go replacements. It observed the old
inactive roots 962 ms, 465 ms and 162 ms after deadline for Go → Go,
Rust → Go and Rust → Go overlay respectively. These are observation delays.
The temporary matrix exclusions were removed after verification.
