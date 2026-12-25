# Delayed former-owner starts after failback

## Original failure

Actions 51785883308 on bd19278b, job 160095784255, artifact 17850308816.
At 13:20:13.253 UTC the previous retry trial completed a forwarded five-event
workflow on B at v2. B terminated the linked successor at .264 and A observed
v11 at .269. A logged the first shard 2 rejection at .415 and repeated it
49 times in total through 13:21:49.492. The missing-prefix guard ran before
acknowledgement. The next reset began at 13:20:15.388. Its fork
`e0c4aa34-3e66-4ba8-972d-b3fefd4dd514` had events 1–6 on A but lacked B's
v2 termination. The old logs do not identify the rejected task or the reset
shard. The explanation below reproduces the mechanism, without claiming the
original artifact proves the specific blocking workflow.

## Isolated reproduction

Dispatch `namespace-smoke.yml` with `global_restore=true` and
`former_prefix=true`. The test pins two workflows to shard 1, first establishes
the marker's start, then holds either the other v2 start or only its close.
Both are terminated on B before failback. A must observe v11 before release.
The sender is B and the receiver is A, so `sender` in the existing forward
matrix names the Rust **receiver** of this reverse stream. `receiver` runs
Rust on B. Capture task ID, run, workflow, shard, wire ack, persisted B reader
and both local histories with redirection off.

Baseline 51792686849 at 1028b68e reproduced the missing-prefix difference.
Go→Go 160117517883 and Rust→Go 160117518113 installed both three-event
histories and reported wire cursor 1048604. Rust→Rust 160117518315 emitted
start 1048589, close 1048596 and marker close 1048602. The receiver rejected
the first task and left the initial workflow absent and the marker at two
events. Go→Rust 160117518516 likewise stopped at 1048588 with wire cursor
1048584, absent workflow and two marker events. The durable cursor stayed
at 1048576 even in the Go control. The production five-minute shard write
interval exceeds the 90-second trial. The comparison alone uses a two-second
interval and a one-second first write, retaining strict cursor checks.

## Repair boundary

Only a complete, single-version start at event 1 with matching workflow,
original run and first run and no continuation predecessor may take the
passive BrandNew path. The source still has to own the recorded former epoch.
Other current runs, missing prefixes, reset metadata, bundled successors and
wrong-owner or future versions remain guarded. The receiver-side negatives
change workflow ID, first run ID and predecessor separately on the same task.
They require redelivery without an unsafe ack before the unmodified start.

## Verification

Actions 51794386141 on 108fdc06 passed 8/8 across all Go/Rust pairings
with and without the established start. In Rust→Rust job 160122913857 the
first three altered deliveries of 1048589 left the wire cursor at 1048584
and persistence at 1048582. After the valid fourth delivery both workflows
matched at three events, wire advanced to 1048604, persistence advanced to
1048590 then 1048604, beyond marker close 1048602. Go→Rust 160122913598
also advanced past marker close 1048601 to 1048604 on both cursors.
Formatting by Actions 51794383039 produced d6c32781.

On d6c32781 expanded CI 51794786984 passed all 352 comparisons and eight
Worker replacements. Live 51795023233 passed 28/28. In job 160124941949
the original owner observed the termination of reset fork
`ddd88f7f-0291-4338-9de0-4d1ab449c72d` after two duplicate deliveries.
M3 verified the same commit with prefix 51798230729 (8/8), restart and
backfill 51798234060 (10/10), mTLS 51798237564 (8/8) and History 51798241053.
Separate Worker 51798244510 failed the DLQ fixture's role comparison. M3
owns the follow-up f85859c6. Do not treat this branch as entirely green.
