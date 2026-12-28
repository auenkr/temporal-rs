# Replicated heartbeat renewal before standalone activity promotion

Base `736a46b73` covered StartToClose promotion and replicated completion
with a pending timer. Incremental heartbeat tests checked checkpoint data.
Neither established that a renewed timer would fire on the promoted owner.

[Baseline 52140806762](https://github.com/auenkr/temporal-rs/actions/runs/52140806762)
at `805e215d3` passed pinned Go and failed Rust before renewal. The receiver
had zero matching physical heartbeat timers. Earlier 52140786779 was cancelled
while correcting a fixture variable and provides no comparison.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` adds a stamped timer on
RecordHeartbeat. The activity handler in `chasm/lib/activity/tasks.go` rejects
wakes older than the latest heartbeat plus the timeout. `chasm/tree.go` tracks
physical status locally and schedules the earliest pure task. Deletion of old
physical tasks is best effort. In Rust `import_standalone` previously scheduled
only an initial leading StartToClose timer. Preserve the local queued deadline
before replacing the root. Materialize a leading heartbeat or StartToClose on
create or changed root, avoiding a second wake for an unchanged queued time.
Keep the replicated logical deadline, stamp and transition. Existing expiry
checks still validate the currently stored timer against the wake time.

[Paired 52142519643](https://github.com/auenkr/temporal-rs/actions/runs/52142519643)
at `a719fb6f269846dc6c79448573fdcebb517f1f10` used a Go active owner and Go
peers with only standby History varied. Dispatch `history-renewed-heartbeat.yml`.
A real eager attempt with one allowed attempt, 30s heartbeat and 120s
StartToClose received one checkpoint about 12s after starting. Before promotion,
the standby exposed the same checkpoint, count and timestamp. SQL retained the
original timer bytes and showed the new leading CHASM timer and one physical
wake at its rounded visibility time. Both owners observed promotion before
the original deadline. The attempt was still running with its checkpoint five
seconds past that deadline.

| Standby | Job | Original due / renewed due / closed UTC on 2026-12-27 |
| --- | --- | --- |
| Go | 161234541475 | 17:13:42.683737089 / 17:13:54.694754176 / 17:13:54.696835513 |
| Rust | 161234541683 | 17:13:15.095422837 / 17:13:27.107030148 / 17:13:27.111332313 |

Both returned the exact Heartbeat timeout with checkpoint details and
MaximumAttemptsReached, Outcome v2/count 3. CHASM rows and outcome were stable
12s later. The test establishes pending stale work and no premature expiration.
It does not trace individual queue dequeues, force cleanup, exercise multiple
attempts or renew across a restart. No source timer gate or clock override.

Same-revision paired regressions passed for [StartToClose promotion](https://github.com/auenkr/temporal-rs/actions/runs/52142578815)
and [completion before overdue promotion](https://github.com/auenkr/temporal-rs/actions/runs/52142582547).

## Two replicated renewals before promotion

M2 pick `0d8b67a3a01f582cce7815bdcced20a13677df39` on `140dde23a` from
`wip/m2-repeated-heartbeat`. Dispatch `history-repeated-heartbeat.yml`.
[Repeated pair 52144421068](https://github.com/auenkr/temporal-rs/actions/runs/52144421068)
and [single-renewal control 52144437823](https://github.com/auenkr/temporal-rs/actions/runs/52144437823)
passed on that commit with pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
Only standby History varied. No Rust changes were needed.

Send distinct checkpoints about 9s and 18s after start. After each heartbeat
check the source count, timestamp and details against the receiver, decode the
leading logical timer and match one physical timer at its rounded visibility.
Before promotion require the exact bytes of each superseded timer still in
PostgreSQL. Promote before the original 30s deadline. Five seconds past each
old deadline and before the next one, require Running on attempt one, count
two, the second checkpoint and timestamp, no close time and no outcome.

| Receiver | Job | Original / first renewal / final due / closed UTC on December 27, 2026 |
| --- | --- | --- |
| Go | 161240574068 | 17:32:31.770881309 / 17:32:40.779418581 / 17:32:49.779844175 / 17:32:49.782031475 |
| Rust | 161240574422 | 17:31:28.628431625 / 17:31:37.634428705 / 17:31:46.636572572 / 17:31:46.639744936 |

Each final Heartbeat timeout carried the exact second checkpoint and
MaximumAttemptsReached. One Outcome at version 2, transition count 4, the
ordered CHASM rows and execution db_record_version remained stable on a
second read 12s later. The single-renewal jobs 161240634403 and 161240634618
retained transition count 3. These observations cover a single eager attempt
without a restart. They do not trace timer dequeues or guarantee future
stability beyond the readback window.
