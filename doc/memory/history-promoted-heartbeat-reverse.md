# Reverse replication after promoted heartbeat expiry

Base `246a0dccf`. The original Go owner stays online as the reverse receiver.
Only the standby History process changes before promotion. Go is pinned at
`6f1263af4e13f70502187053004d4680d582e043`. Run the branch caller
`history-promoted-heartbeat-reverse.yml` for both completion and final
expiry across both replacement directions on disposable PostgreSQL.

Check the former owner's local database independently of its Describe
response. LastAttempt and LastHeartbeat must match the promoted owner's
data bytes and last update transitions. At closure also compare Outcome.
Public checks cover run, status, attempt, checkpoint, last failure, start
and schedule times, close and result or terminal cause. Backoff must arrive
before scheduled dispatch and pickup before the next heartbeat deadline.
The fixture waits for replica pickup before responding to attempt two.
Final convergence has a 30s bound. Each cell's ordered CHASM rows and
execution record version must remain unchanged across the final 12s
poll with no additional worker token. No writes are retried.

## Difference and integration

[52303030949](https://github.com/auenkr/temporal-rs/actions/runs/52303030949)
at `6a09327a0` passed the four sender-to-replica comparisons. Both Rust
sender jobs nevertheless showed version 2 counts 4/6/7 at backoff, pickup
and closure. Go showed 4/5/6. Rust rewrote the logical scheduled dispatch
as an immediate transfer before pickup. Pinned Go sends directly to
Matching. M2 already fixed that write in `b2c4e345f`. Commit `c3ad32778`
reuses its Rust hunks for verification on this base. Skip that commit
where the M2 fix is present. The new comparison requires 4/5/6 explicitly.

[52306976758](https://github.com/auenkr/temporal-rs/actions/runs/52306976758)
at `212b85074376f04584b9a3f05dd7762a623c47ac` **failed overall**.
Both completion jobs (Go→Rust 161767707694, Rust→Go 161767707691) and
the Rust→Go limit job 161767707055 passed all strict checks. Go→Rust
limit job 161767707636 timed out on the pre-existing Matching partition
unload probe before the standalone fixture began. Its deadline and
failure are unchanged.

[52309028915](https://github.com/auenkr/temporal-rs/actions/runs/52309028915)
at `af010e48f7e7ef34c41a8f5036d788412948a4ad` selected only the unexercised
Go→Rust limit job 161774634838. It passed with the same Rust and evals
code, three timer rows intact, version 2 counts 4/5/6, exact timeout cause
and stable rows in both databases. The selection change was reverted.
Together the two strict runs cover all four cases. These results cover
two attempts and one original Go receiver. They do not demonstrate a Rust
reverse receiver, replication stream task counts, failback after expiry
or stability beyond the observation window.

## Isolated reverse receivers after promotion

[Actions 52322621508](https://github.com/auenkr/temporal-rs/actions/runs/52322621508)
passed all four jobs on `91a9f1b69252e8c8f7c15065d5b456113073394e`
from `12f69dc78`. Use `history-heartbeat-receiver.yml`. Both cells start
with pinned Go History. After the two renewals and promotion to version 2,
only the demoted History process is killed, reaped and replaced. Its Go
and Rust replacements share the same topology, with independent disposable
databases per job. The promoted Go sender remains running. The fixture
checks all three History executables through /proc and retains the M2
dispatch fix already on the base.

| Receiver | End of attempt two | Job | Former History PID change | Go sender PID |
| --- | --- | --- | --- | --- |
| Go | Completion | 161820955309 | 25226 → 25902 | 25309 |
| Rust | Completion | 161820955576 | 24959 → 25625 | 25039 |
| Go | Heartbeat timeout | 161820955435 | 25961 → 26614 | 26046 |
| Rust | Heartbeat timeout | 161820954935 | 24649 → 25307 | 24734 |

Each receiver read checkpoint two before the original deadline with
unchanged local CHASM rows, execution database version and nonempty
physical timer rows across replacement. All four matched the sender's
LastAttempt and LastHeartbeat data and transitions at backoff and pickup,
then those nodes and Outcome at closure. The observed version 2 transition
counts were 4, 5 and 6. The exact completion result or MaximumAttemptsReached
timeout with its prior cause survived replication. Both databases remained
stable and no extra worker token appeared over the final 12s.

No additional production change was needed. This tests a cold receiver
with the first attempt already persisted and a live Go sender. It does
not cover missing-state repair, a simultaneous Rust sender and receiver,
another failback or longer observation. Read polling timestamps include
the polling interval and do not measure transport latency.

## Simultaneous Rust sender and receiver

From `2a524b71a`, use `history-heartbeat-rust-pair.yml` on
`wip/m5-heartbeat-rust-pair`. Go starts the eager activity and Rust holds
the standby. After promotion the old Go History is killed and replaced
with Rust before the original heartbeat deadline. The promoted Rust
process stays in place. The harness verifies both Rust History executables
and both Go peer groups before backoff and after the final observation.
The Go sender controls remain in 52322621508.

[52351904073](https://github.com/auenkr/temporal-rs/actions/runs/52351904073)
at `613ec928a` failed both backoff comparisons. The sender stored attempt
two with stamp 2 and started stamp 1, but the receiver kept the old
LastAttempt. Both active-reverse-receiver-rust.log artifacts reported
`invalid eager activity snapshot or retry regression` before acknowledgement.
The fresh Rust sender can send a complete tree without a prior acknowledged
base. The importer admitted later attempts only on incremental mutations.

[52354116973](https://github.com/auenkr/temporal-rs/actions/runs/52354116973)
passed both jobs at `797b1f39f5ed566ee304a6edd6f0b29fa9eeaf63`. The
same-run receiver now distinguishes full snapshots from the current owner
whose ordered history covers every local transition and advances the tip.
It reads the prior attempt before full replacement, rejects regression
and preserves replacement semantics for removed paths. Creation and fork
repair retain the original attempt-one restriction.

| Outcome | Job | Rust sender PID | Rust receiver PID |
| --- | --- | --- | --- |
| Completion | 161929029716 | 26463 | 27083 |
| MaximumAttemptsReached | 161929030138 | 25216 | 25819 |

Both retained checkpoint two across the superseded deadlines. Database
nodes and public reads matched at version 2 counts 4, 5 and 6. Completion
returned the exact result. Final expiry retained the prior timeout cause.
Both databases were stable with no extra token over 12s. These two jobs
cover a preexisting first attempt and a live promoted sender. They do
not exercise missing-state repair, divergent retries, malformed input,
another failback or longer-term stability.

## Combined History with terminal failback, December 29

Branch `wip/dec29-cb4f9e` starts at `b3834b9249ad59cf534f377427ba26c92755c3d0`,
which descends from `829fde410306469907d35842b378ab774cb44dd5`. Pick
`ab9643be39b057387509bb3b4743a59b38824a29` once. It includes the Rust
snapshot fix from `797b1f39f` and reverse coverage through `12aef0ed2`.
The base already has direct dispatch. Its cancellation replay, delivery
gates, native swaps and existing peer selections are retained. Only the
reverse fixtures use the new return to version 11. The three push callers
are restricted to the isolated branch.

Each reverse case completes or exhausts the second attempt after two
heartbeats. It verifies version 2 counts 4/5/6 at backoff, pickup and
closure. After the first 12s quiet poll on the promoted owner, the fixture
returns the namespace to the original cell. Both cells must observe version
11 and the original owner must pass the existing four-shard ownership
probes. A second 12s poll on that owner must receive no additional token.
The closed run retains its version 2/count 6 outcome. The two sets of
ordered CHASM rows and execution record versions remain unchanged against
each cell's own pre-failback baseline. Describe must still agree on the
result or exact timeout cause, checkpoint, timestamps and attempt.

All targeted jobs passed on the first push at the implementation SHA.

| Actions run | Cases | Passed |
| --- | --- | --- |
| [52445165237](https://github.com/auenkr/temporal-rs/actions/runs/52445165237) | Go→Rust and Rust→Go standby replacement, Go reverse receiver | 4/4 |
| [52445165174](https://github.com/auenkr/temporal-rs/actions/runs/52445165174) | Promoted Go sender, isolated Go and Rust reverse receivers | 4/4 |
| [52445165162](https://github.com/auenkr/temporal-rs/actions/runs/52445165162) | Both reverse endpoints Rust | 2/2 |
| [52445165120](https://github.com/auenkr/temporal-rs/actions/runs/52445165120) | Existing delayed failover path trigger, both directions and demotion timings | 8/8 |

Rust pair jobs 162237565382 and 162237565706 retained their exact History
and Go peer process IDs across failback. All ten reverse cases logged
the version 11 terminal stability marker. This is failback after closure
with a preexisting first attempt. It does not cover takeover in flight,
missing-state repair, divergent retries or unbounded duplicate observation.
No consolidated suite or strict evidence run was dispatched here.
