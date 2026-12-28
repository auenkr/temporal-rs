# Retry after promoted standalone heartbeat expiry

Base `b8635e2f4` covered one-attempt expiry only. The standalone retry
fixture covered worker failure, not promoted timeout. Run
`history-promoted-heartbeat-retry.yml` for warm, cross-binary and retry-limit
cases. See `history-cold-renewals.md` for the one-attempt controls. Only standby History changes; Go pin
`6f1263af4e13f70502187053004d4680d582e043`, disposable PostgreSQL.

Baseline `52150334966`: Rust skipped the passive pure timer for maximum
attempts two. Go scheduled attempt two; the retry failure is exactly
`activity Heartbeat timeout` with Heartbeat type and **no** details in the
failure. The latest heartbeat stays separately on the activity and poll.
Terminal timeout instead embeds details. Rust now materializes the passive
heartbeat timer and uses the existing retry policy and stamped dispatch.

`52152791061` passed both warm legs and Rust→Go. Go→Rust persisted stamp 2
but Matching dropped pickup with `missing activity node` at 18:41:07 UTC
(artifact inspection `52154549374`). The final poll's short-context error
was secondary. Go stores empty `RequestData` as Proto3 with SQL NULL;
Rust stores zero bytes. For an existing data node only, Rust now decodes
the absent body as default request data. No extended poll or write retry.

`52154717255` passed at `ca6361d5e`, including formatting. Times UTC on
2026-12-27. Each replacement carried the exact second checkpoint.

| Standby | Job | Dispatch due | Started |
|---|---|---|---|
| Go | 161273609943 | 18:54:57.554791896 | 18:54:57.558850118 |
| Rust | 161273609744 | 18:54:18.710500633 | 18:54:18.722209010 |
| Rust→Go | 161273609982 | 18:55:22.320735609 | 18:55:22.323840091 |
| Go→Rust | 161273610100 | 18:59:01.595441431 | 18:59:01.606791987 |

Swaps preserve both renewals and three physical timer rows. Superseded
deadlines did not replace attempt one. Final expiry produced count/stamp 2,
started stamp 1 during ten-second backoff, then started stamp 2 at pickup.
The same run completed with the exact result, unchanged ordered CHASM rows
and no additional worker token over 12 seconds. Original one-attempt swaps
passed jobs 161273609994 and 161273610014. This measures worker-visible
delivery, not internal enqueue count, further expiry, reverse replication,
local retryable starts, or duplicate absence beyond the observation window.

## Combined verification after e0c07f200

[Actions 52283153232](https://github.com/auenkr/temporal-rs/actions/runs/52283153232)
passed all six jobs at `2dcb162144b514b98b86e4b0e02c3b077ba13380`.
The original one-attempt matrix passed separately in 52277567173.
The M2 base already schedules retryable expiry, arms timers at pickup and
chains the previous failure on terminal expiry. This integration reuses
the comparisons through `216278e96` with the current stamp checks. The
Rust changes admit replicated heartbeat wakes for retryable eager
activities while retaining the single-attempt StartToClose guard, and
decode an existing empty RequestData data node on replacement pickup.
The Go-origin SQL body was NULL and Rust-origin body was zero bytes.
Missing nodes still fail.

| Standby History | Completion job | Pickup after scheduled dispatch | Retry-limit job |
| --- | --- | ---: | --- |
| Go | 161688099563 | 2.530 ms | — |
| Rust | 161688099485 | 9.526 ms | — |
| Go → Rust | 161688099462 | 10.457 ms | 161688099546 |
| Rust → Go | 161688099015 | 3.444 ms | 161688099575 |

Each job verified the exact ten-second backoff from first-attempt
completion, count and stamp 2 with started stamp 1 then 2, and checkpoint
two at pickup. All four swaps retained the three physical timer rows.
With no worker completion, attempt two expired 55 seconds after pickup
plus 3.193 ms on Rust and 2.523 ms on Go. The final failure contained
checkpoint two and the first timeout as cause, with MaximumAttemptsReached.
All jobs retained stable durable rows and observed no extra token for 12s.
This covers two attempts on an eager start, without measuring internal
enqueue counts, reverse replication or longer-term duplicate delivery.

## M2 integration

On 1e4e81111 the original b8635e2f4..e0a72079b patch conflicts with
the newer timer import and fixture wiring. Used ee8288075..246a0dccf
once, keeping the termination operator and omitting source-branch push
triggers. The manual workflows retain warm, cold, swap and retry-limit
coverage. The six successful comparisons in 52283153232 cover the
source revision 2dcb16214. Combined verification follows below.

At b36ed88a8, Actions 52288149510 passed eight renewal comparisons and
52288144649 passed six retry comparisons including terminal expiry in
both swap directions. The seven conditional bootstrap jobs were skipped
and excluded from counts. These tests cover promoted activity execution,
not Rust-origin pending reset.
