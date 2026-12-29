# Former-owner input backfill after failback

Base 4c4ff3482, Go 6f1263af4e13f70502187053004d4680d582e043.
Go service/history/workflow/context.go conflictResolveEventReapply skips
UpdateCurrent. The relevant case is delivery of a non-current remote branch
to the active owner in ndc/history_replicator.go and transaction_manager.go.
workflow_resetter.go keeps signals and turns an accepted Update with an
embedded request into an admission with origin Reapply. Keep the separate
local losing-suffix guard in resolve_replication_fork.

[Pinned Go control](https://github.com/auenkr/temporal-rs/actions/runs/52552349907)
at 652b916b7 passed. The relay holds a real v2 suffix after the shared
schedule at event 2. B signals twice, starts the workflow task and accepts
an Update with a payload. A regains ownership at v11 and signals before
the release. The current branch must be 2@2,6@11 with the original winner
prefix, two ordered signals and the same Update request admitted once.
The database must show the non-current 7@2 tip and the admission pointer.
The receiver restarts against the same database with the source ACK held.
The retry must preserve the complete public history and advance both wire
and stored cursors beyond a later marker on the replacement stream.

The fixture uses the existing global-restore legacy HistoryV2 configuration,
including disabled transition history and shorter shard checkpoint intervals.
It does not test a current task already picked up by a worker, a competing
reset, live registry conflicts, accepted Updates without requests, other
command sequences, general failover flush, closed snapshot repair or a
crash inside the persistence transaction. No direct active-owner RPC bypass.

[Rust receiver](https://github.com/auenkr/temporal-rs/actions/runs/52553661871)
at 660e90278 passed. Run 01a2c275-2576-7919-bbb4-4f459f554c0f retained
the two branches and admission b6d5f3de-98c5-433b-9c5a-47faf7874bda.
Stream 2 retried and delivered the marker. Wire and persisted cursors both
reached 1048622 past marker 1048611, with six unchanged events. The Rust
write includes the retained batches and winner mutation in one UpdateCurrent
request. Redelivery checks the stored event bytes before returning success.
The final commit applies the runner's formatting diff and replaces the
branch push trigger with manual selection. The manual trigger was not run.
