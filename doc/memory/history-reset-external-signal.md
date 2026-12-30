# Reset after an external workflow signal crosses History ownership

Select only `external_reset` in History direct ReapplyEvents. Go Frontend and Matching stay in place. Each case uses a new sender and receiver. The original History owner processes a real SignalExternalWorkflowExecution command naming the receiver run. The replacement owner performs a public reset at the receiver's first workflow task completion (event 4).

The distinction between the original and reapplied event is intentional. The pinned Go [signal API](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/history/api/signalworkflow/api.go) passes the external execution to the event builder. The [resetter](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/history/ndc/workflow_resetter.go) calls [AddWorkflowExecutionSignaled](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/history/workflow/mutable_state_impl.go), which passes nil for the external execution. The request ID survives even after the transient deduplication row has been removed.

- Before handoff, require sender initiation 5, acknowledgement 6 pointing to initiation 5 and the exact receiver, and task schedule 7. Wait for zero pending sender signal rows and zero receiver signal request rows. Receiver event 5 must identify the sender run, carry a nonempty request ID, and match name, payload and header.
- Check both executable identities, PID change, increasing shard range and unchanged receiver execution data, version and next event ID 7 through replacement.
- Require reset failure event 4 to link the old and new runs. By default compare the entire signal attributes message after clearing just the external execution, then require task schedule 6. With explicit signal exclusion require schedule 5 immediately. Check the current running fork in SQL for the corresponding next ID, signal count and empty request set.

This exercises a settled same-namespace transfer with an explicit target run. Pending sends, transfer retries, cross-namespace delivery and resets of the sender remain separate. The fixture uses the direct suite's transition history disabled configuration.

## Paired evidence

[Job 162962947393](https://github.com/auenkr/temporal-rs/actions/runs/52659182065/job/162962947393) at d42d39e6c passed the comparison and formatter checks. [Trace artifact 18204165178](https://github.com/auenkr/temporal-rs/actions/runs/52659182065/artifacts/18204165178) records receiver version 6 in all four swaps. Go → Rust and Rust → Go preserved one signal by default (shard ranges 2 → 3 → 4), and zero with exclusion (4 → 5 → 6). No production discrepancy was observed. Use the net delta from 7aaa98680 to omit the temporary push activation.
