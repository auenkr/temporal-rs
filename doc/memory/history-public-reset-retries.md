# Public reset retries across History replacement

Base `966ac1701`. Select `public_reset=true` alone on History direct
ReapplyEvents. This uses the [reset ID matrix](history-reapply-reset-request-id.md)
and the public WorkflowService on the unchanged Go Frontend. Each
configuration runs Go to Rust then Rust to Go on independent workflows.
Only the rollback job disables history.enableResetWorkflowRequestIdDeduplication.

The worker completes the original workflow in five events. Every request
pins that completed base run and workflow task finish 4. Send the same
nonempty reset UUID twice, gracefully replace History with the fork's
workflow task still pending, then send it again. Check process executable,
PID change, increased shard ownership range and stable execution info
and version through replacement. For each response check the original
three-event prefix, reset failure at 4 with both identities, pending
schedule at 5, current SQL join, next ID 6, execution count and persisted
start request mapping. Re-read the original history after the sequence.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` compares the request
to the current run's CreateRequestId in service/history/api/resetworkflow/api.go.
The namespace setting controls which ID is written when creating a fork.
Rust engine/reset.rs follows that ordering. Under rollback an ordinary
reset UUID differs from the inherited start UUID, so retrying can supersede
a live reset run. This is relevant to clients retrying an ambiguous response.
The fixture uses sequential calls with successful responses, explicit base
IDs and graceful process replacement. It does not simulate lost responses,
concurrent callers, a configuration change between calls or a Rust Frontend.

## Paired evidence at 11474746b

- [Default job](https://github.com/auenkr/temporal-rs/actions/runs/52617660586/job/162823801566)
  and [trace](https://github.com/auenkr/temporal-rs/actions/runs/52617660586/artifacts/18186356929).
  Both sequences returned one fork across all three calls. SQL stayed at
  two runs including the base. History, row version 3, state and info
  bytes remained unchanged on retries.
- [Rollback job](https://github.com/auenkr/temporal-rs/actions/runs/52617660586/job/162823801116)
  and [trace](https://github.com/auenkr/temporal-rs/actions/runs/52617660586/artifacts/18186461678).
  Both sequences produced three distinct forks with the original start
  ID. SQL counted two, three then four runs. Each superseded fork
  terminated at event 6.

All four replacements advanced the shard range. Both jobs passed formatting.
No public History divergence was observed and no runtime changes were needed.
Take the net diff from `966ac1701` to omit the disposable trigger.
