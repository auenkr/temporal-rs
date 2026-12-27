# Different standalone runs for one activity ID

`wip/m5-standalone-run-conflict` starts at 92ecfb737. Dispatch `namespace-smoke.yml` with `global_restore=true` and `history_case=activity_failback_run_conflict`. The original active History varies. All other peers use Go 6f1263af4e13f70502187053004d4680d582e043. The relay holds an eager start, the namespace changes owner, and the promoted owner starts a distinct run with the same ID before seeing the old start. The second trial reverses the direction on a fresh ID.

Baseline 52125315736 showed Rust rejecting `standalone current run conflict` and then failing to verify the missing winner. Go selected the incoming newer run and generated a separate termination for the displaced local run. The first harness left that frame queued, failing its next round. The corrected harness consumes the frame and validates its exact outcome.

Final pair 52126593658 passed at 0e5f9435dc9e83dc4154f8c8f771e39124eee6cc. CI 52125833252 passed the check job on bf8475cc4 before the final harness assertions.

| Job and handoff | Displaced run | Current run |
| --- | --- | --- |
| Go 161183514231, 1 to 2 | 01a2b80f-573d-7b5a-bc69-ba7cb23f4b65 | 01a2b80f-5f6d-76f5-9caa-b9ebe87e5468 |
| Rust 161183513894, 1 to 2 | 4265fb51-2952-4c9e-9ae5-47718a5718e8 | 01a2b80e-e602-7683-b675-3956a924587e |
| Go 161183514231, 2 to 11 | 01a2b80f-6d00-72d3-a6ae-83f955cbe9e2 | 01a2b80f-78e9-7716-92dc-8868651dfad2 |
| Rust 161183513894, 2 to 11 | 01a2b80e-f41e-7794-ae69-fe1b7f682263 | d8bdddc3-6e18-4f1a-8928-728814a0f456 |

The Rust receiver uses a single current-run update to terminate the local running loser at its original version with active transaction policy and install the incoming winner passively. A delayed older start goes into a noncurrent zombie record. Its terminal update bypasses the current pointer. Rust emitted a full termination snapshot while Go sent a mutation from 1. Both cells reported the exact `Terminate Workflow Due To Version Conflict.` failure with terminated failure identity `history-service`, unspecified retry state and attempt 1. Persisted Outcome bytes and transition matched the wire.

Both explicit winner and omitted-run queries agreed with PostgreSQL `current_chasm_executions`. Its run ID, version, state, status and xmin, plus winning CHASM rows and db_record_version, remained unchanged across delayed start and termination. The original winning token completed successfully. Both runs were checked after completion and again for the first ID after failback. No application retries or changed deadlines.

This covers distinct failover versions, running eager activities and ordered late start then termination. Equal-version clock ties, replacing an already closed current run, missing initial state and intermediate noncurrent heartbeat updates remain outside this change.
