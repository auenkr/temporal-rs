# Workflow ID policies on duplicate starts

Go pin `6f1263af4e13f70502187053004d4680d582e043`. In
`service/history/api/startworkflow/api.go`, a known request ID takes precedence
over conflict and reuse handling. For a fresh request against an existing ID,
`service/history/api/workflow_id_dedup.go` consults conflict for a running
execution and reuse for a closed one. An unknown enum number in the selected
policy yields Internal with that number. Rejecting all unknown values at the
Frontend would also reject requests where Go never consults that policy.

Rust's prost enum getters returned Unspecified for unknown numbers. Candidate
`c8327ba69` carries the raw fields to the shared History resolver and uses
`GoEnum::go_name_of` for diagnostics. Start, SignalWithStart and multi-operation
callers share that resolver. Existing signal routing, deprecated-policy migration,
validation, start-rate checks, error masking defaults and schema are unchanged.

## Live probe

Use the PostgreSQL business-ID matrix with `terminal_business_ids=true`,
`EVALS_WORKFLOW_POLICIES=true` and `DYNAMIC_CONFIG=config/workflow-policies.yaml`
from the evals directory. The config exposes Internal details only for this
isolated test cluster. Keep production masking enabled.

Each Frontend starts its own delayed workflow. A fresh start with conflict 77
and reuse 78 must report conflict 77. Reusing the rejected request ID with
USE_EXISTING attaches it despite reuse 78. Replaying with both unknown values
must return the original run, first run, options-update link and current status
while running and after termination. A fresh ID then reports reuse 78. History
must contain only start, one options update with the attached ID and termination.
This probes public StartWorkflowExecution. SignalWithStart and multi-operation
are compile coverage only for this change.

[Focused run 52995567343](https://github.com/auenkr/temporal-rs/actions/runs/52995567343)
on verification commit `dbe8ae289` checked out candidate `c8327ba69`.
Both PostgreSQL jobs passed (Go History 164088719779, Rust History
164088720231), each with Go and Rust Frontends. All four combinations passed
the exact diagnostics, attachment, replay and history assertions. Go vet,
Rust formatting and the locked server build passed. The pre-fix mismatch
was identified by source inspection, without a separate baseline run.

## SignalWithStart and ExecuteMultiOperation

For the caller-specific probe use `EVALS_POLICY_CALLERS=true` in place of
`EVALS_WORKFLOW_POLICIES` with the same isolated config and matrix. The
public callers differ even with the same conflict 77 and reuse 78 fields.

* SignalWithStart routes a running workflow to signal delivery unless the
  conflict policy explicitly requires termination or failure. The creator
  and a second signal have distinct request IDs. Both responses, including
  their different Started flags and signal links, must replay unchanged
  while running and after termination with the default deduplication setting.
  Only a fresh ID on the closed run reaches reuse 78. Resolve current history
  by workflow ID and check both signal IDs in order and terminal state.
* ExecuteMultiOperation uses a real SDK counter workflow. Replay of the first
  completed update returns 1. A fresh start and update must report Internal
  conflict 77 on start and Aborted on update. The original start request ID
  with a new update ID must increment to 2. After termination, that completed
  update still returns 2 with terminated status. A fresh start and unprocessed
  update must report Internal reuse 78 and Aborted. Current history must
  identify the original run and contain exactly two accepted and completed
  updates. A completed update takes precedence over start policy evaluation.

[Focused run 52997045865](https://github.com/auenkr/temporal-rs/actions/runs/52997045865)
on verification commit `988ef4ce7` checked out `7fa05db2e`. Go History
164093642222 and Rust History 164093641663 passed both probes through each
Frontend. All four combinations recorded two signals and two updates on
their respective workflows. No further production mismatch was observed.
These are sequential retries with default deduplication and termination,
not concurrent calls or replays of an incomplete update.
