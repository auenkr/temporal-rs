# History chain tails and pending schedule patches

Candidate cb1d7a7415185986d47a5abc19a9112d0fd34b49 on
wip/dec30-tails-schedule-6eb80c59c starts at 6eb80c59c above main
e522713ef. Both ranges descend from the specified bases. All five files
from 969f35ba5..543597782 match the History tip. Five of the six files
from 789f81cbf..0c476952e match the schedule tip. Only the scheduler_patch
hunk was applied to evals/cmd/evals/main.go, preserving the base's four
History activity selectors and scheduler_update_handoff selection. The
only workflow delta adds optional timeout_tail and canceled_tail inputs
to history-state-backfill. The failed_tail and default baseline, restart
and promote selections remain available. Shared caches and the attempt
verifier are unchanged.

## Earlier focused evidence

- [Canceled tails](history-state-canceled-tail.md) passed
  [52784539885](https://github.com/auenkr/temporal-rs/actions/runs/52784539885).
  A command closes the workflow with matching completion linkage and no
  next run. An extra cancellation request event is outside this fixture.
- [Run timeout tails](history-state-timeout-tail.md) passed
  [52787586039](https://github.com/auenkr/temporal-rs/actions/runs/52787586039).
  The workflow-initiated successor has no retry policy or next run. This
  covers timeout before polling, excluding execution-wide expiration.
- [Pending schedule patches](schedule-selected-handover.md) passed
  [52776280209](https://github.com/auenkr/temporal-rs/actions/runs/52776280209).
  Each candidate pair retained index 2 and completed two ordered runs.
  The lone pending leader is admitted in the instrumented manual fixture
  under the existing run, callback and backoff restrictions.

## Combined verification

The CI API returned zero matching runs before a single full=true dispatch
of [52790046546](https://github.com/auenkr/temporal-rs/actions/runs/52790046546).
The standard matrix does not rerun the focused selectors above.

The single full run on cb1d7a741 ended in **failure** after 24m17s
(16:18:41–16:42:58 UTC, 2026-12-30). Only Clippy failed in the
[workspace job](https://github.com/auenkr/temporal-rs/actions/runs/52790046546/job/163400623910).
Formatting, the all-target build, workspace tests including six remote
snapshot guards, Go checks and the 9,893-message protobuf comparison
passed. Both binary jobs and all eight lanes passed. The
[verifier](https://github.com/auenkr/temporal-rs/actions/runs/52790046546/job/163415647889)
selected all eight attempt-1 artifacts and confirmed 22 scenarios in each
of 23 reports across 16 service combinations. All ten artifacts belonged
to the tested SHA and were unexpired at review.

Clippy reported needless_update on remote.rs line 628. The timeout test
specified both fields of WorkflowExecutionTimedOutEventAttributes.
41af9da9d7e0d43a70c897d532b5d4f53efd70e2 removed only the redundant
default update. No runtime code, assertions or lint settings changed.
[Focused verification 52792156490](https://github.com/auenkr/temporal-rs/actions/runs/52792156490/job/163407915153)
at 355623ba3 used that corrected source plus a disposable workflow.
Workspace formatting, cargo clippy --workspace --all-targets --locked -- -D warnings
and all six remote History snapshot tests passed in 5m20s. The temporary
workflow was removed afterward. There was no second full dispatch.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check (Clippy failed) | 163400623910 | 585 | none |
| Build Go | 163400624472 | 143 | 18256778395 |
| Build Rust | 163400624598 | 842 | 18258427841 |
| rust_matching | 163409698853 | 574 | 18257798320 |
| baseline | 163409698860 | 379 | 18258666655 |
| rust_frontend | 163409698904 | 566 | 18259625478 |
| rust_history | 163409698917 | 563 | 18258003761 |
| rust_frontend_history | 163409698957 | 544 | 18258048053 |
| rust_together | 163409698966 | 563 | 18258768787 |
| rust_history_matching | 163409698971 | 546 | 18259441078 |
| rust_frontend_matching | 163409699318 | 539 | 18259370728 |
| All combinations passed | 163415647889 | 7 | none |
