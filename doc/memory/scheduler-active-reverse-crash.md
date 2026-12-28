# Active BUFFER_ALL recovery after the legacy commit

Based on `t3/m1-scheduler-reverse-active` at `6b29ea2a9`. The existing `scheduler_to_workflow_active` scenario retains its clean export and exporter restart, then seeds a separate active schedule through pinned Go `6f1263af4e13f70502187053004d4680d582e043`. Only History changes. The matrix label names the exporter, not the recovery owner.

The second export uses the paused fixture's PostgreSQL advisory lock on the source close transaction. Before killing History, independent reads require the source still open but paused, a migration marker recording the original unpaused state and notes, and one committed current running V1 execution. The pending root survives rollback byte-for-byte at the protobuf field level. The opposite History executable must close that same paused source and clear the marker before the single explicit replay. Replay returned `FailedPrecondition: schedule closed` and left the closed root unchanged in both directions.

Before the kill and again after replay, the decoded V1 start input matched the full Go conversion of the persisted scheduler, generator and verified invoker. The same running blocker was current, both deferred starts matched their original protobufs in enqueue order (request suffixes `-1`, `-2`, descending timestamps), and neither deferred target had an execution. The legacy run ID was unchanged and unique.

## Evidence and M2 handoff

Actions run `52121480407`, job `161167134354`, passed on 2026-12-27 at `45063d9532279b4d4c0e5d32d926047093aa62da`. Artifact `17981112804` (`evals`), SHA-256 `1d997cfa5962b3d0634ddb1ba536d9fa7ab0b001dc1bdd8f633c88656cdb8dcb`.

| Export → recovery | Verified PIDs | Retained V1 run | Running blocker run |
| --- | --- | --- | --- |
| Go → Rust | 29329 → 29463 | `01a2b7e912e775e3ae4ba8d97c1d15ee` | `01a2b7e8-fc75-7436-9659-456b135edf22` |
| Rust → Go | 30291 → 30425 | `443d96607ee24eccab52c33f32e2d44a` | `01a2b7e9-acb7-7bf5-b864-db2f6106118e` |

Integrate the three scenario files on top of the active reverse migration base. The temporary Actions caller was removed; select `scheduler_to_workflow_active`, one iteration, in the existing eval workflow. No additional production change, deadline extension or application retry. One crash per direction; no claim about callback delivery, blocker completion, subsequent draining, or a tick during recovery. The idle-only scenarios were not rerun in this job.

## Combined History verification

`wip/m2-active-reverse-crash` at `061e9a751` includes the active export base `6b29ea2a9` and recovery through `c7297798a`. The three scenario files and Rust conversion match `45063d953`. The cleanup removed only the temporary caller and its two workflow inputs from the source branch. M2 retained its existing reusable inputs and dispatched `scheduler_to_workflow_active` once through Evals.

Run `52168449867` passed both directions (artifact `17999658157`). Go → Rust retained legacy run `01a2b9491ecf7781ad855373cbb7621f` and Rust → Go retained `28291c50bbd141f080d18ae089fea915`. Each preserved its running blocker and both deferred request IDs in enqueue order across recovery. The clean export and restart controls passed too. Archival `52168434887`, delayed failover `52168434826`, readiness `52168434837` and import `52168434911` also passed. This scenario ends before the blocker completes or deferred work drains.

## Blocker completion and ordered drain after recovery

`wip/m5-scheduler-reverse-crash-drain` extends `061e9a751`. Actions `52174989906`, job `161338742189`, artifact `evals` `18002591558` passed at `fecd370ba7bb6825521dfa5684b305ccf6e70483` with one iteration of `scheduler_to_workflow_active`. The temporary workflow caller was removed. Earlier clean drain `52130828202` covered real callback delivery without the crash at source close. Here the existing active seed retains HasCallback=true without attaching a real callback. V1 WatchWorkflow drives the drain.

All earlier export, rollback, opposite-owner recovery, input, replay and zero-target checks remain. The original V1 run scheduled long polls at events 8 and 19 for the exact first execution IDs of the blocker and first target. Complete the blocker and each target by polling its exact workflow task run and require successful results. Pinned Go 6f1263af uses nominal UTC seconds in target IDs. All four paths drained in enqueue order, with the later nominal timestamp first. PostgreSQL showed zero targets with the blocker open, one with target one open and exactly two after completion. The same single V1 run stayed current and the closed source root remained protobuf-equal.

| Export and recovery | Retained V1 run | Target nominal times on 2026-12-27 UTC |
| --- | --- | --- |
| Go clean restart | `01a2b97a3191710598bc05d95e1bc6c8` | 21:48:36 then 21:48:35 |
| Go → Rust crash, PID 30047 → 30203 | `01a2b97a727a7d0581eaaa5ccb6fed50` | 21:48:52 then 21:48:51 |
| Rust clean restart | `f6c343a791944ee1a79e0a52978ae010` | 21:49:18 then 21:49:17 |
| Rust → Go crash, PID 31044 → 31157 | `31333e9ac95044d6ac972951b2ca2c39` | 21:49:36 then 21:49:35 |

Initial run `52173026585` drained Go's clean case but the final prefix query also selected its expected target executions. Use schedulerRoot with exact lookup after drain and count targets independently. No production changes, application write retries or deadline extensions. This verifies successful no-result completions, without a periodic tick or a second crash during the drain.

M2 runs this watcher check only for the active seed. The real callback cases already complete their targets in `drainReverse` and return before this check. The source run above covers the isolated active scenario.

## Second History replacement while target one is open

`wip/m5-scheduler-second-drain-crash` extends `f63788158`. Actions `52177029922`, job `161345390118`, artifact `evals` `18004120595` passed at `ef108b2a59804d6c90e3d604826117a987bdb23f`. One iteration per exporter on pinned Go `6f1263af4e13f70502187053004d4680d582e043` and Rust History. The earlier clean callback comparison used a graceful swap. This fixture kills History after the original V1 run schedules a long poll for the first target and before completing that target. The mixed paths also retain the earlier crash after the V1 commit. The log's crash flag describes the export phase only.

| History path | History PIDs | First target retained across downtime | Second target |
| --- | --- | --- | --- |
| Go control | 29766 → 29897 | `01a2b98a53c57f308e0c9dbd376566e6` | `01a2b98a69dc708fb89426042c8df8c0` |
| Go → Rust → Go | 30120 → 30249 → 30388 | `162c14fb853e4af0806e3f756b10e5c2` | `01a2b98aca4c75b7a008606ebc71c50a` |
| Rust control | 31018 → 31128 | `71102e8ffdc04ac98458b9e2e732c6be` | `40efea9afb7d4ae9a3af603a2a7b7380` |
| Rust → Go → Rust | 31359 → 31490 → 31613 | `01a2b98b8545724fa44ca71729c44cd2` | `552841d38ed646c285882818bb67d909` |

Before the drain kill, while down and after recovery, PostgreSQL showed one target, the same running first target and V1 run, and an unchanged closed CHASM root. Only History changed PID and its recovered executable was verified. Re-reading the original watcher checked the same first execution ID. Both exact runs completed in enqueue order with descending nominal timestamps and exactly two target executions. No production changes, added write retries or deadline extensions. This checks durable executions through successful completion, without asserting uninterrupted RPCs, real callback delivery or behavior after later ticks. Temporary Actions caller removed.

## First periodic tick after draining both deferred targets

`wip/m5-scheduler-resumed-tick` extends `b414afc36`. Actions `52179775846`, job `161354192614`, artifact `evals` `18005490435` passed at `004b729f1b64c3a5dd368370fe22cbb537639775`. Initial run `52179309821` caught a missing loop brace before execution. The temporary caller was removed. Only the active comparison and this note remain in the net delta.

Keep the hourly interval and set its UTC phase to the whole second 55 seconds ahead of fixture initialization. Require the ordered drain and two-target SQL check to finish before that instant. Pinned Go `6f1263af4e13f70502187053004d4680d582e043` and mixed paths retained the prior watcher, crash and run checks. The first periodic execution had the expected timestamped ID, scheduler identity, task queue, TemporalScheduledById and TemporalScheduledStartTime, and started no earlier than nominal. Complete its exact run. Query the original V1 run for exactly one matching recent action with the same target and run, four actions including the seeded blocker, zero buffered and the next time one hour later. Require exactly three target rows, one unchanged current V1 run and unchanged closed source root.

| History path | Nominal UTC on 2026-12-27 | Start after nominal | Periodic execution |
| --- | --- | --- | --- |
| Go control | 22:34:32 | 33.7 ms | `01a2b9a4-24e1-7b0f-87ce-d4593dc2c2ab` |
| Go → Rust → Go | 22:35:27 | 28.5 ms | `01a2b9a4-fbb4-7708-b54f-0971aa5e60cb` |
| Rust control | 22:36:29 | 41.7 ms | `415fa451-3d0a-4b72-b665-f04bdd175e76` |
| Rust → Go → Rust | 22:37:24 | 34.7 ms | `956dc89d-2975-42bd-ba53-add51828771d` |

One observation per path. The following hour was checked as a prediction only. No subsequent firing, real callback delivery or latency guarantee is established. No production change, deadline extension or write retry.

M2 uses the 55-second first tick only for the active export scenario. The shared callback and timeout scenarios retain their 30-minute offset so an unrelated periodic target cannot enter their drain checks.
