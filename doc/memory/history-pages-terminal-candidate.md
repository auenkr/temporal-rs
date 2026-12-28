# Consolidated History candidate 56f24b5c4

Candidate `56f24b5c470283b701a6be85be01602923c54f63` on `wip/m2-history-pages-terminal` retains pinned Go `6f1263af4e13f70502187053004d4680d582e043`. It descends from the verified seven-route revision `212820d07` via M2 `b609fe0aa`. The existing registrations, scheduler, operator and namespace recovery fixtures were retained. The new runtime deltas combine completion pages through `3a7c5ee6e` with displaced terminal handling through `f06b92b5c`. No default namespace pagination setting changed.

## Integrated scope and candidate run ledger

The following 13 CHASM methods are tracked separately from the strict HistoryService inventory. All 13 integrated methods passed the listed candidate comparisons. Namespace recovery covers local apply with zero peers. Peer fanout remains open.

| CHASM methods | Actions |
|---|---|
| PauseActivityExecution, UnpauseActivityExecution, ResetActivityExecution, UpdateActivityExecutionOptions, PollActivityExecution, DeleteActivityExecution | 52382825170 |
| TerminateActivityExecution, TerminateNexusOperation, DeleteNexusOperation | 52382825200 |
| WorkerService.RecordHeartbeat | 52382825403 |
| TriggerNamespaceMutation with local apply recovery | 52382825313 |
| UpdateSchedule, ListScheduleMatchingTimes and update handoff | 52382904058, 52382909161 |

Both paging workflows and delayed termination passed. Completion paging tests exercise the existing RespondWorkflowTaskCompleted method. Runs 52382825225 and 52382825205 cover enabled and disabled operation and four replacement directions. Run 52382825293 checks delayed typed activity termination and prior terminal cases with a controlled relay. Neither feature adds a new method. Full workspace CI is 52382882871.

## Strict inventory

HANDOFF 52382888383, SYNC 52382893464 and traced all-scenario PEERS 52382899015 use separate refs pinned to the same candidate to avoid shared concurrency cancellation. The unchanged checker joined the default and legacy DLQ HANDOFF windows, SYNC and PEERS in Actions 52387643275, artifact 18086968919. Of 79 methods, 70 had paired successes. DescribeWorkflowExecution also had four unmatched rows, excluded from paired credit.

CancelNexusOperation and InvokeStateMachineMethod were rejection-only. CompleteNexusOperation, CompleteNexusOperationChasm, ImportWorkflowExecution, ReapplyEvents, ReplicateEventsV2, ReplicateWorkflowState and StreamWorkflowReplicationMessages were unobserved. Separate probes do not alter this classification.

## Prior eager verification

Actions 52379507759 passed at `5bc788fe7`, job 162016130876, artifact 18087850253. Each side passed 30 cases with 24 inline grants, 25 Matching starts, 49 completions, two pre-start cancellations and two legacy rejections. The six persisted identities and deployment mutation checks passed. This predates the completion-page merge.

## Workspace verification

Full CI 52382882871 passed on the candidate, artifact 18091497602. Job 162027666765 passed formatting, Clippy, Rust build and tests, Go harness checks and protobuf comparisons. Job 162037452637 passed the Go baseline, individual and combined Rust swaps and isolated Rust Worker comparisons against all eight Go Worker controls. Earlier CI 52381580971 also passed on 9646bde01.

The follow-up documentation commit removes temporary candidate push triggers and keeps manual comparison entry points. The tested SHA above identifies the source of all candidate evidence.

## Concurrent reuse follow-up on wip/m2-combined-reuse-race

Starting at 3536771e6, the combined server still returned an unsupported conflict for a distinct request against a running incumbent. Commit 2abc4c413 reconciled e5f29403e and the race selector from fc1f63aa6 after isolated comparison 52133926260. Same-request replay remains first. Running FAIL conflicts return the incumbent create request ID and run ID in ActivityExecutionAlreadyStartedFailure. Passive imports and the separate replicated conflict resolver are unchanged.

Actions 52397521749 at 2abc4c413 passed seven jobs including race job 162077357379, artifact 18091928892. Three Go controls plus Rust to Rust, Rust to Go and Go to Rust each yielded one eager winner and one typed AlreadyExists rejection matching the winner. Winner replay left SQL unchanged. The predecessor token stayed fenced before and after successor completion. The barrier synchronizes client submissions and does not guarantee database lock contention.

Nine operator jobs stopped at the formatting gate. Commit 638f610c7 applied the runner's line wrapping. Actions 52398322285 at 1ff10fe0f passed precisely those nine jobs. Together the two runs cover the original 15 jobs and the additional race job. The final workflow restores the full matrix and removes the temporary branch trigger. This follow-up adds no strict inventory credit.
