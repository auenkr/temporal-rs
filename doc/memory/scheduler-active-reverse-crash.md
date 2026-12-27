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
