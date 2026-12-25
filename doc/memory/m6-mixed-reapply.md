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

## Delayed mixed events on the HistoryV2 stream

`namespace-smoke.yml` with `global_restore=true` and `stream_mixed=true`
runs the four sender/receiver pairs twice. The v2 owner starts a real shard 1
execution and waits for the replica's exact two-event prefix. It signals the
execution twice, polls the task, then terminates a separate shard 1 marker.
The relay holds the first signal through failback to v11 and disconnects
before forwarding it. The sender must present that same task ID again.
The native cases forward the sender's frames unchanged. The grouped cases
collect the actual two signals and task start in one blob under the start's
task ID and watermark, withholding intermediate frames. This second layout
is a relay control, not a claim about native sender batching.

The initial five-event expectation failed in all four jobs of 51825233587.
Go also produced seven events. The former passive owner now fails the v2
in-flight task with FAILOVER_CLOSE_COMMAND and schedules its replacement
at v11. Run 51826327857 on af587098178a65de8d8989e8996d4ba96fa17047 passed
8/8 with the original five events compared exactly, including the two v2
signals in order, both v11 events checked, and full histories equal on both
clusters. Zero extra signal events appeared. The marker has three events.

| Grouped control | Retried ID | Start ID | Marker ID | Final persisted / wire |
| --- | --- | --- | --- | --- |
| Go/Go 160224652600 | 1048594 | 1048602 | 1048606 | 1048609 / 1048609 |
| Rust/Rust 160224652912 | 1048594 | 1048602 | 1048607 | 1048612 / 1048612 |

Rust/Rust showed wire 1048612 with persisted 1048603 for three seconds.
Require both to exceed the marker. Namespace routing probes check the old
and new owners at both transfers. The source owns v2 and the receiver has
the matching prefix. This is stream catch-up on one branch. It does not
permit a peer to claim receiver-origin events, test a divergent reset via
Admin, or establish exactly-once delivery after a post-commit disconnect.

On that same commit, former-prefix controls 51827393226 passed 8/8 and
backfill/restart 51828138065 passed 10/10, including the Rust rejection
of forged local and future versions. CI 51826367010 passed 352 scenario
runs and eight Worker replacements (job 160228688989). The separate
application_worker matrix 51826370419 passed all 16 service combinations.
No change to runtime ownership checks or event handling was needed.

## Stream loss after receiver commit, before sender acknowledgment

Run `namespace-smoke.yml` with `global_restore=true` and `stream_commit=true`.
This uses native HistoryV2 frames. The relay stops forwarding acknowledgments
as soon as the receiver advertises an exclusive cursor past the first signal.
It holds the later marker on the original stream. While the acknowledgment
is blocked, both local Frontends must return identical seven-event histories
including the original five v2 events and the two v11 failover events. The
sender's persisted reader and the last forwarded cursor must still be at or
before the first signal. Only then does the test break the stream or stop
and replace the isolated receiver History process. Active-side Matching and
Worker stay up. The same task ID must recur on a newer stream before the
marker can pass. Both histories must still equal the pre-disconnect snapshot.

Actions 51835128498 passed 8/8. The strengthened snapshot and stream identity
checks passed 8/8 in 51835972874 on b823593b8b2fa1b539aafe28c8914f36ff6a16d2
(combining 9f17a676 and b925725a). Directions below follow v2 → v11.

| Sender → receiver | Reconnect job | Receiver restart job | First withheld cursor |
| --- | --- | --- | --- |
| Go → Go | 160255430815 | 160255430490 | 1048603 |
| Go → Rust | 160255430847 | 160255430990 | 1048595 |
| Rust → Go | 160255430726 | 160255430704 | 1048603 |
| Rust → Rust | 160255430809 | 160255430701 | 1048595 |

The first withheld cursor varied by receiver in this run. It is an observation,
not a required batching policy. Before disconnect the forwarded cursor was
1048592 and persisted values ranged from 1048576 to 1048592. All eight
replayed 1048594, retained exactly two signals with zero duplicates and
passed a later shard 1 marker (1048605–1048608). Final persisted and wire
cursors were both 1048612. No runtime change was needed.

This tests replay of an already committed history prefix. Direct Admin
ReapplyEvents uses in-memory source IDs and the earlier active restart
comparison observed two additional signals after losing the response.
Do not infer exactly-once Admin delivery from stream replay.

## Integration evidence and divergent reset baseline

b823593b8b2fa1b539aafe28c8914f36ff6a16d2 is 0 behind and 18 ahead of
b925725a22c801a13145fdbd6c3491f43a060edd. Eight files changed, 539 insertions
and 20 deletions. Only replication.rs and replication/reapply.rs change the
runtime. The other six files are the workflow, four Go fixtures and notes.

All 12 candidate workflows passed. CI 51836737165 recorded 352 scenarios
and eight Worker replacements. SDK 51836754467, History 51836741549,
CHASM 51836746134, scanner 51836750136 (35 jobs) and global restore
51836758656 (28 jobs) passed. Focused runs covered stream commit 51835972874,
stream mixed 51836766778, active restart 51836774622, passive mixed 51836782355,
backfill 51836789664 and former prefix 51836797206 (46 jobs together).

The separate divergent reset probe in 83ecb9af exposed a pre-existing gap.
Run 51837696410 had four Rust winner failures before cancellation. Control
2b2ae121 used the exact Rust tree of b925725a (f6e54b60) and exact evals tree
of 83ecb9af and 4082b3e0 (f1609565). In 51843199353 all four Go winners
passed. All four Rust winners failed before disconnect on shard 1 with
`former-owner branch conflict` (jobs 160278510593, 160278510606,
160278510658 and 160278510691). The receiver stalls before acknowledgment.
The guard is unchanged and runs before the candidate's duplicate checks.
The earlier mixed redrive condition requires a direct call and does not
apply to this stream. Keep the divergent reset repair separate from the
same-branch and direct reapplication evidence above.
