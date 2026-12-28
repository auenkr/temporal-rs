# Worker delivery after a lost standalone pickup

`history-validity-delivery.yml` calls `namespace-smoke.yml` with the incremental activity failback setup. These cases stop before namespace promotion. They replace the active History process on its existing PostgreSQL database. The public Frontend and Matching stay on pinned Go `6f1263af4e13f70502187053004d4680d582e043`. Each job has independent disposable active and standby databases.

The original History owner accepts eager attempt 1 and schedules attempt 2 after failure. The fixture waits for a real queued reference and replica catch-up. For Rust → Go, Rust owns the activity from creation and Go is the standby. One worker issues one public poll against a single read/write partition.

The disposable `pickup-delivery.py` overlay holds the first successful stamp-2 History response in the Matching process. The fixture verifies its request ID, Matching PID, component reference, worker, start time and one version increment against persisted `LastAttempt`. It kills the History owner, verifies the replacement executable and sole listener, then releases the overlay to return Unavailable. Matching runs its own retries. The fixture never submits a pickup or constructs a token. It decodes the returned token for assertions and passes the original bytes to public completion.

## Go baseline

* `52148969247` did not prove loss before the pickup budget expired. The single-partition control `52150794336` confirmed injection with roughly ten seconds remaining. With a five-minute start-to-close timeout, the poll returned empty within its 40-second budget. A fresh request for an already started task was obsolete.
* With 15 seconds start-to-close and three attempts, `52152714482` reached completion but teardown killed replacement History when the poll context ended. Keeping the process on the cluster lifetime fixed cleanup.
* `622b75c05`, run `52154194275`, job `161271934955` passed. Attempt 2 committed at version 3 → 4. After Go → Go replacement a different request ID received `ObsoleteMatchingTask` with `invalid transition from Started`. The same poll delivered attempt 3 with stamp 3 after 17.00416141 seconds, with prior StartToClose failure. Completion moved version 6 → 7 and wrote one successful Outcome. Identical and conflicting replays both returned typed NotFound with the exact activity ID and left the rows unchanged.

## Scope

Reconnection timing matters. The paired fixture requires a failed same-ID Unavailable and a fresh obsolete dispatch for timeout recovery. If the same-ID retry succeeds, it requires exactly the original two identical success records, unchanged committed rows, original timestamp and reference. Both paths require one durable completion and two rejected duplicates. This does not establish multi-partition behavior, namespace promotion, or delivery to concurrent workers.

## Paired evidence

Actions `52156294570` at `53534b0c3c9a16e3e717df2c49d98e38d0d59e1d` passed all three delivery jobs.

| History owner | Job | Lost pickup version | Delay to attempt 3 | Completion version |
| --- | --- | --- | --- | --- |
| Go → Go | 161278664478 | 3 → 4 | 17.005037156s | 6 → 7 |
| Go → Rust | 161278665018 | 3 → 4 | 17.013800853s | 7 → 8 |
| Rust → Go | 161278665047 | 4 → 5 | 17.004454112s | 7 → 8 |

All three recorded the same-ID Unavailable followed by a different stamp-2 request rejected as obsolete. All three delivered attempt 3 with StartToClose, one successful Outcome and exact NotFound duplicates with no row change. Successful same-ID delivery was unobserved. The extra version in each mixed case occurs during the retry owned by Rust. The measured pickup and completion each advanced exactly once.

Earlier `52155148814` job `161274992031` inserted an additional Go → Rust swap before the worker poll. Public Describe still reported Scheduled attempt 2, but the CHASM rows plus version differed after takeover. That separate pre-pickup difference remains unresolved. The final reverse job uses Rust from creation and only replaces History after the lost pickup commits.

Integration base `5482405c6`. Import `92512849e` is the Rust timeout retry dependency from `d008686d6` with existing validity and obsolete handling preserved. Skip that import if already integrated. Fixture changes are limited to `evals` and `.github/workflows` between base and tested SHA. The push wrapper targets only `wip/m5-validity-delivery`.

## Combined M2 delivery

Actions 52291423178 passed at ffc505c09171e1fd8d38a17f5244126a5e4d6249
with the existing Rust timeout implementation and a manual workflow.
Go → Go (161715671321), Go → Rust (161715671877) and Rust → Go
(161715671966) rejected the obsolete stamp-2 task and delivered stamp 3
after StartToClose in 17.005, 17.015 and 17.005 seconds respectively.
Each required one completion and two rejected duplicates without further
row changes. This covers replacement after committed pickup only. The
earlier pre-pickup row difference remains open.

Follow-up [queued takeover](history-queued-takeover.md) reproduces and fixes the pre-poll mutation and extra retry dispatch write in a separate three-owner sequence.
