# Standalone retry pickup across promotion during replication lag

[Actions 52139322003](https://github.com/auenkr/temporal-rs/actions/runs/52139322003) passed at `97217438fad00912685bb2a32cbc8739ea2966d9`. Use `namespace-smoke.yml` with `global_restore=true`, `history_case=activity_failback_incremental`, `fixture=validity-promotion`. The wrapper is `history-validity-promotion.yml`. Go `6f1263af4e13f70502187053004d4680d582e043` owns the source. Only standby History changes. Both clusters have disposable Postgres databases.

| Promoted History | Job | Artifact |
| --- | --- | --- |
| Go | 161224289923 | 17988725092 |
| Rust | 161224289673 | 17988432404 |

The relay holds the real Go Matching retry transition (version 1, count 2, stamp 2) following eager attempt one. Source validity returns true. Standby validity returns Unavailable `stale state, please retry` before and after promotion to version 2. Both namespace descriptions and a missing workflow probe on the affected History shard establish ownership. The old owner rejects direct RecordActivityTaskStarted with a typed NamespaceNotActiveFailure and unchanged storage. The promoted owner rejects the same reference as stale with no write. After release and durable catch-up, validity returns true. The same request ID starts attempt two. Replaying it preserves the stored attempt, stamp, started stamp, exact component bytes, worker, request ID and start time. A competing ID returns FailedPrecondition `invalid transition from Started` with ObsoleteMatchingTaskFailure and unchanged CHASM rows and record version. Final validity is false. Each job checks five validity and five pickup calls.

In 52135901745 Rust checked the attempt stamp before execution freshness and rejected the delayed mutation as `standalone mutation gap or fork`. Subsequent reconnects reported `non-history replication task`, which obscured the first failure in the log tail. Inspect the full receiver artifact. Go replay preserved the start while the storage snapshot changed across replay and competition. Check logical identity around replay and isolate the competing write check. Run 52137330232 passed after sharing the lease freshness check, accepting the direct predecessor's mutation and aligning the Started rejection. Run 52138580407 proved that requiring the old version in namespace failover history blocks initial catch-up. Go's `maybeUpdateFailoverHistory` appends the new version. Final code checks the exact persisted base, same source version, next count, local promotion, no recorded intervening version, incoming lineage, current run and running state. New initial imports still require the current owner.

Apply `cfa862f1b..97217438f` plus this note over the earlier lag and source fixture changes. The promotion branch uses `efc6e4085` plus the source fixture only. Retain other combined dispatch and timer work when resolving context. No timer creation changes. The eval directly drives History using queued bytes. It covers sequential competing requests and a single delayed mutation. It does not establish automatic Matching redispatch, simultaneous worker races, multi-hop failover, timer behavior or stream recovery after a broken connection.

## Combined M2 verification

[Actions 52249838513](https://github.com/auenkr/temporal-rs/actions/runs/52249838513)
passed Go job 161578296384 and Rust job 161578296725 at `0d69783af`.
The combined receiver requires an incremental base equal to the stored tip
for the delayed path and retains existing fork and closed-run checks.
Timer creation and duplicate pickup handling were unchanged.

Each job logged five validity probes and five direct pickup calls. Both
returned Unavailable while held across promotion, accepted attempt two
after catch-up, preserved its exact start timestamp on replay and rejected
the competing request with FailedPrecondition “invalid transition from Started”.
Final validity was false. This covers one delayed mutation and sequential
requests. Automatic Matching redispatch and multi-hop failover remain outside
the comparison.

## Overlapping pickups after catch-up

[Actions 52140476215](https://github.com/auenkr/temporal-rs/actions/runs/52140476215) passed at `ab07bb88b5ac9af4f5219cdf1c54cc4ef6931815` on `wip/m5-validity-race`. Apply the range after `0163c6c80`. The same `validity-promotion` selector now releases two ready goroutines together after the durable catch-up and valid response. Both use the actual queued component and stamp, distinct request IDs and distinct worker identities. The fixture requires their client RPC intervals to overlap. Either worker may win.

| Promoted History | Job | Artifact | Winner | Execution record version across race |
| --- | --- | --- | --- | --- |
| Pinned Go | 161228010073 | 17988478161 | competing-worker | 3 → 4 |
| Rust (standby PID 23231) | 161228009764 | 17989076642 | promoted-worker | 3 → 4 |

Each pair member produced one successful attempt-two start and one FailedPrecondition `invalid transition from Started` with ObsoleteMatchingTaskFailure. The single version increment is measured before replay. Winner replay returned the original start time. Stored LastAttempt matched the winner's request ID, identity, time, component bytes, attempt 2 and both stamps 2 before and after replay. Loser replay returned the same typed rejection without changing CHASM rows or record version. The reference then validated false. Each job made five validity calls and six direct pickup calls including the former-owner and held probes. No production changes were needed for this extension.

This checks one overlapping client pair per implementation over a shared gRPC connection. It does not measure server critical-section timing, repeated stress, or automatic Matching redispatch.

## Combined M2 pickup race

[Actions 52254523332](https://github.com/auenkr/temporal-rs/actions/runs/52254523332)
passed at `455040d7d` on Go job 161593357442 and Rust job 161593357838.
Both logged overlapping client calls, one persisted start (record version
3 → 4), successful attempt-two replay, typed rejection of the loser and its
replay, and final validity false. The promoted-worker won in both jobs.
Either identity is legal. This extends the earlier sequential checks with
one race per receiver. No service changes were required.

## Replay on the other History implementation

[Actions 52142054242](https://github.com/auenkr/temporal-rs/actions/runs/52142054242) passed at `5e61b0b426d0ac599303d6df9d3396c5031bbb85` on `wip/m5-validity-swap`. Apply the range after `760d31a91`. Use `namespace-smoke.yml` with `global_restore=true`, `history_case=activity_failback_incremental`, `fixture=validity-swap`. The push wrapper is `history-validity-swap.yml`. The original `validity-promotion` selector retains same-owner replay.

| Race → replay | Job | Artifact | History PIDs | Winner |
| --- | --- | --- | --- | --- |
| Go → Rust | 161233059351 | 17990120036 | 25244 → 25406 | promoted-worker |
| Rust → Go | 161233059382 | 17989785955 | 23403 → 23613 | competing-worker |

Both runs observed overlapping pickup RPCs and one execution record increment from 3 to 4. After the race, only the promoted cell's History process was gracefully stopped and replaced. The fixture verified each executable against `/proc/<pid>/exe` and sole ownership of listener 8234. The database, config, Frontend, Matching, Worker and direct client remained in place. Each replacement observed Started attempt 2, returned false for the original reference before replay, and retained byte-identical CHASM rows and the same record version through both reads.

Each replacement accepted the winning request ID with the original timestamp. Both persisted LastAttempt observations matched the winner's exact request ID, worker, start time, reference bytes, attempt and stamps. Loser replay returned FailedPrecondition `invalid transition from Started` with ObsoleteMatchingTaskFailure and no storage change. Final validity remained false. Each job checked six direct validity and six direct pickup calls. As in the same-owner test, winner replay allows a record version change while requiring identical start identity. This covers one graceful same-database process switch per direction following an acknowledged race. It does not cover crashes during commit, lost responses, or redistribution through Matching. No production code changed.

## Combined M2 replacement after pickup race

[Actions 52261506527](https://github.com/auenkr/temporal-rs/actions/runs/52261506527)
passed at `d46dd7361`. Go → Rust job 161616282761 replaced PID 25035
with 25222. Rust → Go job 161616283363 replaced PID 26533 with 26760.
Both confirmed the new executable on listener 8234. The competing-worker
won both overlapping races, with one record version change from 3 to 4.
The reference was invalid before and after replay. Each replacement kept
the original attempt-two start on winner replay and rejected the loser
without a write. Winner replay checks logical identity independently of
record version. These were graceful same-database switches after acknowledgment.

## Lost successful pickup response before replacement

[Actions 52145417392](https://github.com/auenkr/temporal-rs/actions/runs/52145417392) passed the four measured behaviors at `27d8afd5568919df2464bce48372f2db16e0c374`. Apply after `1b29d5e0a` from `wip/m5-validity-lost`. The isolated `history-validity-lost.yml` wrapper uses the same global incremental scenario with `fixture=validity-lost` for swaps and `fixture=validity-lost-restart` for same-implementation controls. No production or pinned Go changes.

A loopback gRPC relay forwards both competing pickup requests to the promoted owner with retries disabled. Only after the upstream success and separate committed PostgreSQL reads does it suppress that response and return Unavailable with no response body. The loser receives the original typed obsolete rejection. Require exactly two forwards, one upstream success matching the suppressed request ID, and identical committed CHASM rows and DB version at loss and before shutdown. The caller replays the original request directly on the replacement. The harness uses the suppressed response only as an oracle for the original start. This models response loss after commit, followed by graceful process replacement, without a crash during commit.

| Race → replay | Job | Artifact | Winner replay DB version | LastAttempt tuple |
| --- | --- | --- | --- | --- |
| Go → Rust | 161243786477 | 17989663860 | 4 → 4 | unchanged |
| Rust → Go | 161243786967 | 17989544303 | 4 → 5 | rewritten |
| Go → Go | 161243787152 | 17990663220 | 4 → 5 | rewritten |
| Rust → Rust | 161243787214 | 17990917293 | 4 → 4 | unchanged |

Every race advanced version 3 to 4 exactly once. All four winner replays preserved byte-identical LastAttempt data, request ID, worker, component reference, stamps, count and start time. Every loser replay returned the same typed FailedPrecondition and left both the stored rows and LastAttempt transaction ID unchanged. Validity stayed false after replacement and replay.

The strict physical no-write criterion failed for Rust → Go in [52144087626](https://github.com/auenkr/temporal-rs/actions/runs/52144087626). The Go → Go control reproduced the extra write. The final fixture asserts this distinction explicitly using PostgreSQL xmin and the execution version. Rust replay must leave the entire observed snapshot unchanged. Go replay must advance the version once and rewrite the tuple with identical bytes. No duplicate start occurred. Physical no-write is verified only for Rust replay and only for the observed rows. The controls cover one race per pairing.

## Combined M2 lost pickup reply

[Actions 52263948771](https://github.com/auenkr/temporal-rs/actions/runs/52263948771)
passed all four pairings at `218d6b10e`. Each race advanced the execution
version from 3 to 4 once. Winner replay retained exact LastAttempt bytes,
worker, request ID and start time. Loser replay returned the typed obsolete
task error without a write.

Go → Rust (161624349012) and Rust → Rust (161624349307) stayed at version
4 with unchanged observed rows and tuple xmin. Rust → Go (161624348825)
and Go → Go (161624349424) advanced to version 5 and rewrote the tuple
with identical bytes. Only Rust replay avoided the observed physical write.
One race per pair was exercised. No service code changed.

## Complete the recovered second attempt

The earlier standalone terminal fixture uses eager attempt one. The previous lost-response selector ends at replay. [Actions 52146878024](https://github.com/auenkr/temporal-rs/actions/runs/52146878024) extends the latter through completion on `d653c593b1d97b841c2c0a66bdc285e725842a7c`. Apply after `a87f9e576` from `wip/m5-validity-complete`. Use `history-validity-complete.yml` or `namespace-smoke.yml` with `global_restore=true`, `history_case=activity_failback_incremental` and `fixture=validity-complete`.

| Race → replay and completion | Job | Artifact | Replay version | Completion version |
| --- | --- | --- | --- | --- |
| Go → Rust | 161248476543 | 17990279495 | 4 → 4 | 4 → 5 |
| Rust → Go | 161248476837 | 17990683398 | 4 → 5 | 5 → 6 |

After successful replay and rejection of the loser, construct the task token with pinned Go `tasktoken.NewActivityTaskToken` and its serializer using the same fields as Matching `createPollActivityTaskQueueResponse`. The real queued task supplies the namespace, workflow and run fields, scheduled event ID, component bytes and stamp. The replacement History replay supplies the scheduled activity identity and type, attempt, clock and versions. The lost response remains an oracle only. This tests a reconstructed worker token, without automatic Matching redelivery.

Go Frontend accepted RespondActivityTaskCompleted once per direction using the winning worker identity. Each promoted database advanced one version and had exactly one decoded Outcome node with the winner-specific output. DescribeActivityExecution returned the same result, run, Completed status, close time and attempt 2. An identical completion and a conflicting payload using the same token each returned exact activity-specific NotFound with a single empty NotFoundFailure. All observed CHASM rows and the execution record version stayed identical after each rejection. This covers the promoted database only. No production changes were needed.

## Combined M2 public completion after pickup replay

[Actions 52273838076](https://github.com/auenkr/temporal-rs/actions/runs/52273838076)
passed at `4a1d0a6a0`. Go → Rust job 161657103945 kept version 4 on
winner replay and advanced to 5 on completion. Rust → Go job 161657104818
advanced to 5 on replay and 6 on completion. Both logged attempt 2, stamp 2
and one Completed outcome. Both identical and conflicting duplicate requests
returned typed NotFound with unchanged observed storage. The test used a
reconstructed worker token and checked only the promoted database.
