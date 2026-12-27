# Combined History evidence at 87784c5c (wip/m2-history-thirteen)

Collector: `evals/history-coverage/combined_evidence.py`. Workflow: `.github/workflows/combined-history-audit.yml` on branch `audit/combined-history-87784c5c`. Result artifact: `combined-history-audit` from Actions run `52076054528` (headSha `87784c5c`, conclusion success). Every fact here comes from that run. No local analysis.

## Run states (named runs, expected SHA `87784c5cc8d48afbc18f0fff9c424050b287b114`)

| run | name | state | used |
| --- | --- | --- | --- |
| 52068719585 | History deletion | completed, success | yes, no RPC rows (fixture-probe logs only) |
| 52068719587 | History direct ReapplyEvents | completed, success | yes, no RPC codes (setup trace only) |
| 52068719623 | History raw V2 cursors | completed, success | yes, no RPC codes (trace only) |
| 52068719570 | History close-event wakeup | completed, success | yes, no RPC codes (trace only) |
| 52068719583 | History workflow options | completed, success | yes, structured peer and direct rows |
| 52068719586 | History import | completed, success | yes, logs only, no structured rows |
| 52068720921 | CI (dispatch) | completed, failure | excluded (conclusion-failure) |

No run was pending after the poll. No run was at another SHA.

## Deduplicated per RPC

Paired success (both sides identical and OK, no rejection in the same pair):
- `StartWorkflowExecution`, `GetMutableState`, `DescribeWorkflowExecution`, `GetWorkflowExecutionHistory`: `history-options-faults` and `history-options-normal` peer traces.

Success with expected rejections (both sides agree on the non-OK codes):
- `TerminateWorkflowExecution`: probe `history_terminate_direct`, `NotFound`.
- `UnbindSession`: probe `history_unbind_session`, `InvalidArgument`, `NotFound`.
- `UpdateWorkflowExecutionOptions`: direct trace in both options runs, `FailedPrecondition`, `InvalidArgument`.

Disagreements: none. Every compared pair agreed on the set of (caller, code, message).

Missing evidence: 72 of 79 RPCs. Their sides and codes were not observed in any included run.

## Why the other runs add no RPC rows

- `history_close`, `history_raw_v2`, `history-direct-reapply`: trace lines are authority checks or setup phases. They have no RPC codes.
- `history-fixture-retest` compare and schema files: per-scenario timing and schema setup only.
- `history-import-*`: log-only artifacts.

Caveat: the collector parses only `*.jsonl` method rows and `*-probes.log` `stage=... code=...` lines. A run can contain RPC outcomes in formats not parsed here, so "missing evidence" means not in parsed evidence.

## Limits and corrections

- Probe pairs compare stage and code only. `inFlight` and `takeover` are dropped.
- The ReapplyEvents run is `success` but emits no RPC code, so the run passing does not count as evidence for ReapplyEvents.
- CI `52068720921` failed. Its cause was not investigated here, and it contributes nothing to this result.

## Two-run comparison on the frozen revision

Frozen History revision `87784c5c`. Both runs are green and on branch `audit/combined-history-87784c5c`.

| run | collector commit | states (success / success+rejection / missing) | new vs previous |
| --- | --- | --- | --- |
| 52074957026 | 0e2e48c | 4 / 1 / 74 | baseline, no probe parsing |
| 52076054528 | 79c3b06 | 4 / 3 / 72 | adds Terminate `NotFound`, UnbindSession `InvalidArgument` and `NotFound` from probe logs |

Covered by structured evidence (7 RPCs): paired success for `StartWorkflowExecution`, `GetMutableState`, `DescribeWorkflowExecution`, `GetWorkflowExecutionHistory`. Expected rejections for `UpdateWorkflowExecutionOptions` (`FailedPrecondition`, `InvalidArgument`), `TerminateWorkflowExecution` (`NotFound`), `UnbindSession` (`InvalidArgument`, `NotFound`).

Not covered by these two runs: 72 RPCs, including every workflow-task and activity completion path. Two open disagreements from the earlier peer trace (run `52051266755`) are also not resolved here: `UpdateWorkflowExecution` and `RespondWorkflowTaskCompleted` (close-race error text differs).

Next highest-impact uncovered behavior: `CancelNexusOperation`. The Rust handler is explicit and returns `Unknown "handler error (NOT_IMPLEMENTED): not implemented"` after validating the service and operation (dispatch run `52068874876`). It has 5 production Go callers (`chasm/lib`, `client/history`, `service/history`). No structured run covers it, so the Go peer's behavior is unobserved. This is a prediction until a Go and Rust probe pair runs in CI: if Go succeeds, any Nexus cancel through Rust fails. The probe should send a valid cancel and an invalid one to both sides, then compare codes.
