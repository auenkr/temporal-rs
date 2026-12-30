# Canceled Continue-As-New snapshot tails

Dispatch `history-state-backfill.yml` with `canceled_tail=true`. This selects
only the canceled chain cases, not the failed-tail or baseline matrices.
The fixture blocks native history delivery and applies closed snapshots
through ReplicateWorkflowState with transition history disabled.

At Go pin 6f1263af4e13f70502187053004d4680d582e043 the workflow task
handler accepts a CancelWorkflowExecution command without requiring a
separate cancellation request. The generated five-event tail closes at
event 5 with cancellation details and a reference to completion event 4.
Rust now accepts this terminal status only for a workflow-initiated
successor without a next run. The completion link must match, including
when the first task was scheduled in a separate batch after backoff.
An intermediate linked run still bypasses current; the terminal run
uses BrandNew. This change does not cover an extra CancelRequested event,
retry-initiated cancellation, standalone canceled roots or timeout tails.

[Run 52784539885](https://github.com/auenkr/temporal-rs/actions/runs/52784539885)
on d3af3e1b1 passed Go and Rust, formatting and five focused Rust tests.
Both two-run orders and all six three-run orders kept the canceled run
current once present. Before it arrived no predecessor became current.
All 22 chain runs fetched history once each per receiver. Duplicates
preserved event data, branch identity and links. A stale predecessor
returned Aborted without refetch or changes to the checked SQL rows;
replaying the full chain afterwards retained the same owner.
