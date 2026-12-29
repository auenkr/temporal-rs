# Delivery after update callback reapplication

Use the History direct ReapplyEvents workflow with only `update_delivery=true`.
This extends [pending attachment checks](history-reapply-pending-update-callbacks.md)
on `f1cbf6db0`. Only this mode enables transition history and allows HTTP
to the disposable listener at 127.0.0.1 port 18988. The update callback
and request ID mirroring flags are shared with the pending fixture.
No sender, service defaults or missing-update guards changed.

Each History owner gets independent workflows. One running execution has
a warm update registry. The other starts with a terminated execution and
receives the admission on the reset branch. The SDK handler returns the
receiving run ID followed by /1 and keeps the workflow open. Each of two
attachment requests contributes two routes. Require one POST per route,
probe header, successful operation state, run and request in the Nexus
link, matching result and four persisted successful callbacks at attempt 1
within 35 seconds. Check acceptance and completion at events 11 and 12,
the SQL completion pointer to event 12 in batch 10 and SDK replay.

Reapply both attachments again and retry the same public update ID.
Require the original completed outcome and run, unchanged history, execution
version and bytes, unchanged callback nodes and no extra receipt through
the two-second observation. This bounds duplicate detection to the fixture.
It does not test receiver failure, outbound retry or cross-owner resumption.

## Strict failures retained

- [Initial run](https://github.com/auenkr/temporal-rs/actions/runs/52605390253)
  failed the nine-event running expectation. Both peers subsequently showed
  a bad update message on task one, with acceptance received in Completed
  state, then task attempt two succeeded. Require that precise failure at
  event 7 on the warm path. The reset path has admission at 5 instead of 3
  and completes on its first task. Clean first-task delivery on a warm
  direct admission remains unresolved.
- [Transition history disabled](https://github.com/auenkr/temporal-rs/actions/runs/52606731498)
  passed both Rust cases with eight receipts. Go stayed scheduled with
  zero attempts on the running case. [Fresh Go](https://github.com/auenkr/temporal-rs/actions/runs/52608528129)
  reproduced this without takeover. [Logs](https://github.com/auenkr/temporal-rs/actions/runs/52608528129/artifacts/18182032923)
  show outbound tasks 1048622 through 1048625 repeatedly failing with
  `state has empty transition history` before HTTP. Pinned Go
  `go/tests/xdc/nexus_state_replication_test.go` documents this global
  CHASM dependency. The disabled configuration remains divergent.

## Paired verification with transition history enabled

[Job 162796248453](https://github.com/auenkr/temporal-rs/actions/runs/52609638372/job/162796248453)
at `b3ada82d6` passed including formatting and the unsupported guard.
[Artifact 18181403346](https://github.com/auenkr/temporal-rs/actions/runs/52609638372/artifacts/18181403346)
contains the trace. Rust first and fresh pinned Go second each delivered
four requests on each target. All 16 receipts, eight completion snapshots,
four replay and duplicate checks and two expected warm retries passed.
The 35-second gate stayed unchanged. Apply the net delta from `f1cbf6db0`
to omit intermediate diagnostic triggers.
