# Request IDs on resets triggered by remote events

Base `cb796a2ab`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
Select `reset_ids=true` alone on History direct ReapplyEvents. The default
job leaves the namespace setting untouched. The rollback job sets
`history.enableResetWorkflowRequestIdDeduplication=false` for the
disposable cluster. Each job runs Rust History then replaces it with
pinned Go History and uses fresh workflow IDs for the second owner.

Go `service/history/api/reapplyevents/api.go` generates a reset request ID
only when deduplication is enabled. Otherwise `service/history/ndc/workflow_resetter.go`
falls back to findStartRequestID. The ID used to replay the start event
becomes CreateRequestId, which later reset requests use for deduplication.

Rust previously generated an ID unconditionally in this path. Use the
same namespace setting and start_request_id fallback as the automatic
reset path. The fork still gets a new run ID in both modes. Explicit
resets, automatic resets, pending-child restrictions and unsupported
event guards are unchanged.

The fixture terminates a workflow, sends a remote accepted update and
checks the six-event reset history, base and fork identities, current
execution, update admission and scheduled task. It also decodes both
persisted WorkflowExecutionState records. Each must have exactly one
request mapping pointing to WorkflowExecutionStarted at event 1 and
matching CreateRequestId. The base keeps its original ID. The fork must
have a distinct request UUID by default and exactly the original start ID
on rollback. This tests persisted identity, not an end-to-end retry of
a public reset or a live change of configuration.

## Evidence

Both paired jobs passed at `ba74e898f`. The pre-change mismatch was
identified in source. There was no separate pre-change service run.

- [Default](https://github.com/auenkr/temporal-rs/actions/runs/52613844417/job/162810676666)
  produced two fresh fork IDs and two unchanged base IDs
  ([trace](https://github.com/auenkr/temporal-rs/actions/runs/52613844417/artifacts/18183133946)).
- [Rollback](https://github.com/auenkr/temporal-rs/actions/runs/52613844417/job/162810680903)
  inherited the start ID on both forks and preserved both bases
  ([trace](https://github.com/auenkr/temporal-rs/actions/runs/52613844417/artifacts/18183764290)).

Both service jobs exposed an existing gofmt path error masked by tee.
Use replication_reapply.go without the history_ prefix and enable pipefail.
[Formatting only](https://github.com/auenkr/temporal-rs/actions/runs/52615137456/job/162815136268)
passed on the same Rust and Go files with the corrected command.
Use the net delta from `cb796a2ab` to omit disposable trigger changes.
