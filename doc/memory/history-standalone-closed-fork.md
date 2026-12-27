# Competing standalone activity closes

`wip/m5-standalone-closed-fork` extends fc674425f. Dispatch `namespace-smoke.yml` with `global_restore=true` and `history_case=activity_failback_closed_fork`. Only the original active History varies. Other peers use Go 6f1263af4e13f70502187053004d4680d582e043. The existing workflow failback guards precede two standalone runs.

Baseline 52121142103 passed Go job 161166073821. Rust job 161166073432 rejected the version 2 failure snapshot for run 7ed3a9c5-a3bd-4214-8af0-e1be9d14b3ab with `standalone mutation gap or fork` and kept rejecting recovery on verification. The running-only guard excluded an already completed local run.

Rust now permits a competing close through the existing authoritative fork path. The same current run must have a shared start, a full snapshot from the higher current owner and increasing history. Both execution states must be completed. The incoming close time must exist and Outcome must carry the incoming transition. A partial update or running snapshot cannot reopen a closed run.

Pair 52122789048 passed at 8ed5cbf6fc0455706eb44775d1209dbb0e0825dc.

| Conflict at transition count 2 | Go job 161171331551 | Rust job 161171331788 |
| --- | --- | --- |
| Version 2 failure supersedes version 1 completion | 01a2b7ea-5a03-70e8-bcfe-d5b8d43efd99 | 72650ca6-2b30-456f-ac7d-49749bc048a4 |
| Version 11 completion supersedes version 2 failure | 01a2b7ea-72d5-7b0f-beb7-6f5e4e467c1a | 01a2b7ee-71c5-7c5e-ab43-3f06ed1f555b |

The relay held each losing mutation while the issuing database had its exact Outcome and the other database was unchanged. The promoted owner closed the same eager token independently. Both jobs observed a full winning snapshot and verified the close status, attempt, close time presence, exact result or non-retryable failure, retry state, persisted Outcome bytes and transition on both cells before releasing the old mutation. After acknowledgment both ordered CHASM maps and db_record_version were unchanged. The first run was checked again after failback. Rust logged the branch switch and the late failure ignored against version 11. No application retries or deadline changes.

This covers same-run eager completion versus non-retryable failure in both ownership directions. Cancellation, timeouts, different run IDs and attempts to reopen closed executions were not injected.
