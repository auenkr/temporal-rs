# Delayed marker completion across History failback

Use `namespace-smoke.yml` with `global_restore=true` and `delayed_completion=true`.
The pinned Go control and three mixed or Rust pairings run with a warm
reconnection and a cold History receiver restart. Peer labels describe
initial ownership. In the reverse stream, `sender` means Go sends to Rust,
`receiver` means Rust sends to Go and `sender-rust` uses Rust on both sides.

## Why the original expectation failed

The v2 owner accepts two signals, starts the task at event 5, completes it at
6, records a marker at 7 and closes at 8. The relay holds real replication
frames after the first two events until v11 owns the namespace. In initial
run 51878145114 the all-Go job 160390923195 showed 8 source and 7 replica
events, then 7 on both. Confirmation run 51879414586 job 160395034473
verified the exact winning prefix through 5, a v11 `FAILOVER_CLOSE_COMMAND`
failure for the same start and schedule, and a replacement schedule. The
v2 completion loses the race. Keeping eight events current would be wrong.

The Rust receiver logged `former-owner branch conflict` before acknowledgement
(job 160390922872). In the opposite direction the Rust sender rejected the
higher version fork with `replication fork has non-discardable events`
(job 160390923192). After the initial repair both histories converged,
but job 160396403503 in 51879844798 stalled on replay. The sender read the
new current branch for the old closing task. Wire progress stopped at
1048603, before closing task 1048609 and marker workflow task 1048615.

## Supported boundary

On `5789d031749fb4a4185d3db911a93c0f28ffb5aa`, the receiver verifies the
persisted start and failover outcome, forks from the shared start, and
stores the delayed batch without switching the current branch. Replays
compare the stored events. The other owner can supersede this specific
marker-bearing close for a matching failover failure and replacement
schedule. A sender replaying an old queue entry selects the retained
branch only for an exact three-event closing range with matching epoch,
task links and terminal close. It still validates decoded IDs and versions.

This covers one internal marker between task completion and workflow
completion. It does not generalize to arbitrary commands, external inputs,
continued runs, state-based replication or other branch topologies. The
live check compares current histories in full and both persisted branch
tips on both clusters. It does not read every losing event via Admin.
The relay withholds acknowledgement through visible commit, disconnects,
then requires redelivery and both wire and durable progress past a later
same-shard workflow. An empty long poll may be repeated within 90 seconds.
A wrong workflow or task start fails immediately.

## Live evidence

Run 51880856315 passed all eight cases before formatting and negative tests.
Run 51881527133 passed 8/8 on the exact formatted commit. Every cold case
retried 1048594 on a replacement stream and ended at persisted and wire
1048624 with seven unchanged current events and zero duplicate signals.

| Reverse sender to receiver | Cold job | Closing task | Marker task | Pre-disconnect persisted / wire |
| --- | --- | --- | --- | --- |
| Go to Go | 160401743222 | 1048610 | 1048616 | 1048592 / 1048592 |
| Go to Rust | 160401743231 | 1048610 | 1048616 | 1048583 / 1048591 |
| Rust to Go | 160401742884 | 1048609 | 1048615 | 1048592 / 1048592 |
| Rust to Rust | 160401743157 | 1048609 | 1048615 | 1048582 / 1048592 |

The original signal and task-start commit controls passed 8/8 in 51882307861.
Former-owner prefix and absent-reader controls passed 8/8 in 51882310729.
CI 51881523877 passed including the rejection tests and 352 scenario passes
with eight Rust Worker replacements in job 160404630421. All four runs on
5789d031 succeeded on attempt one. The optional SDK grid was skipped by CI.
