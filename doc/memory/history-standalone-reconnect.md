# Standalone replication across a lost acknowledgment and cache eviction

`wip/m5-standalone-reconnect` extends 7a0b7d200 with an opt-in comparison. Run `namespace-smoke.yml` with `global_restore=true` and `history_case=activity_failback_reconnect`. Paired Actions run 52108832320 passed first try on formatted commit 5decdae2974a68b9f58d053a880609d7c50f9b8e. Only the promoted standby History changes. Go peers are pinned to 6f1263af4e13f70502187053004d4680d582e043. The original outbound case and six terminal outcomes still run.

The Admin relay forwards the first heartbeat, withholds the first covering inclusive low watermark, and closes that stream after checking the heartbeat in both PostgreSQL databases. Both jobs replayed the original source task on a different stream. Ordered CHASM rows and execution db_record_version stayed unchanged across replay. The next heartbeat used the acknowledged replay transition as its base.

| Wire observation | Go job 161126836773 | Rust job 161126836276 |
| --- | --- | --- |
| Run | 01a2b783-15ec-7488-a9fc-e52243dd345d | 57511faf-26af-485b-8a75-6c40875aabac |
| Start | 1048636 from zero | 1048589 snapshot |
| First heartbeat | 1048638 from 1 | 1048591 from 1 |
| Blocked watermark | 1048639 on stream 2 | 1048592 on stream 7 |
| Same task again | verify on stream 5 | snapshot on stream 9 |
| Second heartbeat | 1048640 from 2 | 1048593 from 2 |
| Third heartbeat after pressure | 1050694 from 3 | 1049621 snapshot |
| Completion | 1050698 from 4 | 1049623 from 4 |

Between the second and third heartbeat the relay saw 513 distinct eager activity starts on the same replacement stream. The harness waited for source acknowledgments before the third heartbeat. This exceeds Rust's 512-entry per-stream capacity. Go retained its base under this load. Rust safely fell back to a snapshot in both cold cases. No sender change was needed. Both sources and returning Go reported three heartbeats and the exact completion payload. The final database rows and record versions survived failback to version 11. No application write retries or deadline changes were added.

This covers disconnect after commit and before acknowledgment, not a receiver crash or loss before delivery. The pressure activities are disposable and left open. The test does not establish Go's eviction threshold or compare bandwidth, forced sync, history forks or concurrent unacknowledged updates.
