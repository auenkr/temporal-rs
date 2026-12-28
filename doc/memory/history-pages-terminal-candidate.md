# Consolidated History candidate 56f24b5c4

Candidate `56f24b5c470283b701a6be85be01602923c54f63` on `wip/m2-history-pages-terminal` retains pinned Go `6f1263af4e13f70502187053004d4680d582e043`. It descends from the verified seven-route revision `212820d07` via M2 `b609fe0aa`. The existing registrations, scheduler, operator and namespace recovery fixtures were retained. The new runtime deltas combine completion pages through `3a7c5ee6e` with displaced terminal handling through `f06b92b5c`. No default namespace pagination setting changed.

## Integrated scope and candidate run ledger

The following 13 CHASM methods are tracked separately from the strict HistoryService inventory. These are integration targets. A queued run or a historical comparison is insufficient for candidate credit.

| CHASM methods | Actions |
|---|---|
| PauseActivityExecution, UnpauseActivityExecution, ResetActivityExecution, UpdateActivityExecutionOptions, PollActivityExecution, DeleteActivityExecution | 52382825170 |
| TerminateActivityExecution, TerminateNexusOperation, DeleteNexusOperation | 52382825200 |
| WorkerService.RecordHeartbeat | 52382825403 |
| TriggerNamespaceMutation with local apply recovery | 52382825313 |
| UpdateSchedule, ListScheduleMatchingTimes and update handoff | 52382904058, 52382909161 |

Completion paging tests exercise the existing RespondWorkflowTaskCompleted method. Runs 52382825225 and 52382825205 cover enabled and disabled operation and four replacement directions. Run 52382825293 checks delayed typed activity termination and prior terminal cases with a controlled relay. Neither feature adds a new method. Full workspace CI is 52382882871.

## Strict inventory

HANDOFF 52382888383, SYNC 52382893464 and traced all-scenario PEERS 52382899015 use separate refs pinned to the same candidate to avoid shared concurrency cancellation. The join must use these successful inputs and the explicit candidate SHA. The historical 70 paired successes, two rejection-only and seven unobserved on `212820d07` are not candidate results.

## Prior eager verification

Actions 52379507759 passed at `5bc788fe7`, job 162016130876, artifact 18087850253. Each side passed 30 cases with 24 inline grants, 25 Matching starts, 49 completions, two pre-start cancellations and two legacy rejections. The six persisted identities and deployment mutation checks passed. This predates the completion-page merge.
