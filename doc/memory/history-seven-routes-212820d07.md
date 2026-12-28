# History route consolidation at 212820d07

Actions verified 212820d073761fc278eaa252d101d1ac66d3f3c0 with pinned Go
6f1263af4e13f70502187053004d4680d582e043. The parent source checks
52277454179 compiled Go fixtures and checked Rust. Readiness 52277454157
passed. The tested commit applied the runner's formatting and temporary
branch triggers. Cleanup removes those triggers and restores concurrency.

## Seven CHASM routes outside the HistoryService inventory

- 52278145600 passed both paired jobs. TerminateActivityExecution covered
  started predecessor reuse and replay. TerminateNexusOperation and
  DeleteNexusOperation covered same-ID replay (DB and transition each
  advance once), running/current and closed/explicit deletion.
- 52278187811 and 52278192097 passed UpdateSchedule and
  ListScheduleMatchingTimes comparisons and update handoff.
- 52278145539 passed durable WorkerService.RecordHeartbeat on both owners.
- 52278145379 passed TriggerNamespaceMutation including pending local
  apply recovery across restart with zero peers. Peer fanout remains open.

Pending reset termination uses a separate branch and is outside this
result. Both Go controls failed in 52283114515. Investigate the completed
reset assertion before attributing any discrepancy to Rust.

## Strict HistoryService inventory

HANDOFF 52278175523 captured default and legacy DLQ. SYNC 52278179516
and traced PEERS 52278183818 completed the inputs for strict join
52284402806. All passed at the same SHA. Of 79 methods, 70 had paired
success, two had only matching rejection (CancelNexusOperation and
InvokeStateMachineMethod), and seven were unobserved. No method had
only unmatched evidence. DescribeWorkflowExecution and
RecordActivityTaskStarted each also had four unmatched peer observations.

Unobserved methods were CompleteNexusOperation, CompleteNexusOperationChasm,
ImportWorkflowExecution, ReapplyEvents, ReplicateEventsV2,
ReplicateWorkflowState and StreamWorkflowReplicationMessages.
The counts measure observed caller outcomes in these windows. They do
not establish payload equality, exhaust sender paths, or include separate
fixture positives from other revisions.
