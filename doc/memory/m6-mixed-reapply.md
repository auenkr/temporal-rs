# Delayed signals with a trailing workflow-task start

Pinned Go control 51804587741 on 5ba23aa9 ran before the Rust change. The
fixture uses a shard 1 reset sibling with five events. A direct passive
ReplicateEventsV2 request carries two v2 signals (6, 7) and a v2 workflow-task
start (8, referring to schedule 5) after ownership has returned to v11.
Go `ContextImpl.ReapplyEvents` filters with `ShouldReapplyEvent`. The relay
compared the entire Admin event payload with the two input signals, in order.
The workflow-task start belongs only to the losing branch.

The first Admin call commits at the active owner and the relay discards its
reply. The passive sibling stays at five events. Restart the passive process,
retry, then restart again after commit and send the identical duplicate. The
suppressed history must contain the exact eight events, the current pointer
must still name the winner with next event 8, and the fresh active run must
contain only its two original events and two v11 signals. Exactly two Admin
calls reach the owner. Go cohosts History with Worker and Matching here.
Rust restarts History alone. Active History remains up throughout, so this
trial does not establish deduplication across active eviction or restart.

Dispatch `namespace-smoke.yml` with `global_restore=true` and
`mixed_reapply=true`. Rust limits mixed direct redelivery to signals followed
by one pending task start in a single batch. The original signal-only path,
standalone sibling task-start handling, namespace membership, recorded epoch,
base, prefix, clock and transition-history guards remain separate. Wrong
versions, cancellation, unrelated schedules and changed mixed replays must
fail without an additional Admin call. Unsupported event kinds are not
silently discarded. The fault is loss of the Admin reply after commit, not
loss of a replication stream watermark.

Actions 51805532479 passed all four pairings at 8afda008. Jobs 160158349785
(Go/Go), 160158349631 (Rust active), 160158349872 (Rust passive) and
160158349756 (Rust/Rust) all exercised both restarts. In Rust/Rust the
filtered signal calls for da76f76a-32b2-425a-b9ae-2a2cec52278c occurred at
15:22:47 and 15:22:51 UTC, with the final post-restart duplicate verified
at 15:22:55 UTC on December 25, 2026.

On the same runtime commit 8afda008fed5eabdb71d148c8dbe1e953d38f878,
Actions 51806960207 passed all ten backfill controls (four immediate, four
catch-up and two sender restart cases). Expanded CI 51805502613 passed.
Job 160163838356 recorded 352 successful scenario runs across 16 service
configurations, passed the production guard and verified eight replacement
Workers took ownership of both batch workflows and activities. The final
replacement changed PID 52620 to 54487.

## Active restart after a lost Admin response

On 7eefce5e68e16b919bd59c566904dfedd579e08a dispatch namespace-smoke.yml
with global_restore=true and active_restart=true. This selects the mixed
fixture and restarts active History after the lost reply and before retry.
Actions 51814984007 passed Go/Go (160188477918), Rust active (160188478393),
Rust passive (160188478420) and Rust/Rust (160188478408).

All four owners reloaded the exact four committed events. After retry the
original four events remained intact and events 5 and 6 repeated the two
signals at v11 with identical attributes, including request IDs, in order.
The last duplicate after the second passive restart preserved that six-event
history under protobuf equality. The suppressed branch held
all eight events, its winner remained current and the relay saw two calls.

Go MutableStateImpl.appliedEvents and Rust MutableState.reapplied track
source IDs in memory. The observed four signals after active restart versus
two with a warm active owner match across implementations. Do not rely on
exactly-once reapplication after an active restart. No runtime change was
needed. The Go process also restarts Matching and Worker in this fixture.

## Swapping the active History implementation

At 411a5f09, combining 5b54d54b and ebb8d259, `global_restore=true` with
`active_restart=true` now runs eight cases. Active Go History starts on its
own so the active Worker and Matching processes stay up in every case.
The harness waits for the original History process to exit, starts the new
binary against the same database and ports, and reads the committed run
through the existing Frontend before permitting the retry.

Actions 51816573383 passed all eight. Each cell lists the job ID.

| Active History | Go passive | Rust passive |
| --- | --- | --- |
| Go → Go | 160193574454 | 160193574521 |
| Go → Rust | 160193574400 | 160193574366 |
| Rust → Go | 160193574505 | 160193574375 |
| Rust → Rust | 160193574146 | 160193574460 |

Each replacement preserved four events including two committed signals.
Retry appended exactly two duplicate signals, one per original request ID,
for four signals in six events. After the next passive restart, replay added
zero signals and made zero additional Admin calls. The total remained two
Admin calls. The suppressed run retained all eight events including the
workflow-task start. Both swap directions matched the pinned Go behavior.

Default CI 51816570117 passed on 411a5f09738020f876074712b8f18b1b6932add4.
Job 160197362599 logged 352 successful scenarios and eight replacement
Workers. The optional SDK application matrix was skipped by default.
