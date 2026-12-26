# Divergent reset failure before intentional disconnect

Actions 51842693141 tested 4082b3e0. All four Rust winners reached a valid
v11 reset prefix, then released former-owner task 1048605 on shard 1 with
forwarded cursor 1048601. Each active-history-rust.log ends with a Tokio
worker stack overflow and fatal runtime abort. The fatal lines are untimed.
The job's first mixed delivery and active-go.log transport loss bracket the
failure. All times below are UTC on 2026-12-25.

| Job | Artifact | Tokio thread | Delivery | Frontend transport failure | Final host error |
| --- | --- | --- | --- | --- | --- |
| 160276956971 | 17871331876 | 7087 | 20:33:39.694 | EOF 20:33:39.992 | 20:35:11.856 |
| 160276957340 | 17872075256 | 6307 | 20:41:40.392 | reset 20:41:40.548 | 20:43:12.518 |
| 160276957355 | 17871986896 | 7124 | 20:48:55.903 | reset 20:48:56.167 | 20:50:28.067 |
| 160276957407 | 17871921761 | 6473 | 20:44:49.624 | EOF 20:44:49.827 | 20:46:21.792 |

The final availability error is a consequence of losing History. The cold
Rust/Rust receiver also logged transient startup host errors at 20:41:30,
but subsequently served the reset and the stream. Neither the commit proof
nor the deliberate restart was reached. Do not interpret these as replay
failures or fix them by increasing the readiness timeout. The logs locate
the failing phase, not an exact overflowing frame. Keep the base control
51843199353 separate. It stopped on the former-owner conflict guard without
entering the new divergent branch implementation.

## Scoped commit follow-up

0f0e9769 in 51847832494 moved the failure past commit. Jobs 160293426086,
160293426372, 160293426410 and 160293426444 reached commit proof with the
first acknowledgment withheld at 1048606. All four later stalled with both
cursors at 1048606, before the second signal 1048608 and marker 1048613
were acknowledged. Warm History worker threads 6322 and 6577 overflowed.
Cold cases restarted successfully and the replacement processes 6868 and
7414 logged worker stack overflows on threads 6872 and 7418 in
active-receiver-after-commit.log. This is a later failure than 4082b3e0.
Cursor position alone cannot identify the exact stack frame.

## Replay repair and publication boundary

All 13 Actions workflows on `6df7d39d3422955dbf68fb5a07ddb4eb71a316cb`
passed on attempt one. Normal divergent reset 51848838476 passed all eight
warm and cold cases after the ordinary replay frame change. CI 51848841669
logged 352 scenario passes and eight Rust Worker replacements. Other runs
were global restore 51849808485, stream commit 51849811803, mixed stream
51849815041, active restart 51849818403, mixed reapply 51849821937,
backfill 51849825131, former prefix 51849828622, History 51849831966,
CHASM 51849835110, scanner 51849838191 and SDK 51849842242.

The normal replay cases do not prove atomicity across an interruption during
publication. M2 reported a duplicate first signal in Rust to Go and Go to Go
in the separate cut probe 51858553110. Keep that comparison distinct from
the stack overflow above.

On descendant `5cba9a7f901d4c97c0433f6d1d4f4c7e19715d53`, normal divergent
reset 51861002095 passed 8/8 and History compatibility 51861004804 passed.
The isolated namespace ref prevented cancellation of M2's reset_atomic
51860920536, which passed 6/6. The earlier 13-workflow result belongs only
to the earlier commit. Track CI 51860905946 and persistence 51861023408
separately for the atomic change.

## Atomic repair compatibility matrix, December 26, 2026 UTC

All 15 workflows passed on attempt one at `5cba9a7f901d4c97c0433f6d1d4f4c7e19715d53`.
Remote `wip/m2-reset-atomic-fences` and all eight `wip/m6-5cba-*` refs
pointed to that commit. Remote main `b925725a22c801a13145fdbd6c3491f43a060edd`
was an ancestor (0 behind, 32 ahead). The 22-file delta (+1609/-58) covers
History replication, shard writes, SQL publication and tests, server stream
handling, Go comparisons, namespace workflow selection and notes.

In addition to the three focused and History runs above, CI 51860905946
logged 352 scenario passes and eight Rust Worker replacements. Persistence
51861023408, CHASM 51862189456, scanner 51862193307 (35 jobs), and the
application_worker SDK matrix 51862196117 passed. Live global restore
51862167755 passed all 28 jobs. Separate refs ran stream commit 51862170787,
mixed stream 51862173902, active restart 51862177048, mixed reapply
51862180356, history backfill 51862183391 and former prefix 51862186361.
These results exclude subsequent database fence test changes on `0de7cef7`.
