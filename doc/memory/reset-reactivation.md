# Reactivation after a pinned or one-time reset

History validates the override against Matching and signals the version workflow
after persistence. See [reset version override membership](history.md#reset-version-override-membership).
Two focused Evals scenarios check different parts of this path.

## Signal delivery and deduplication

`reset_reactivation` uses a passive recipient at the version workflow ID. Separate
workflow queues avoid reusing one membership result while keeping the same target
version. A draining revision 19 produces no signal. Inactive revision 17 (pinned)
and 18 (one-time) each produce one event. A repeated 17 and stale 16 add none.
Check identity, name, absent payload and the UUID v5 of each revision again after
Go History takes over. This tests observable delivery, not the number of RPC attempts.
Actions 51649560571 passed all eight combinations at 62ea1615. Full CI 51649497063
also passed. This scenario does not run the deployment state machine.

## Live deployment workflow

`reset_live_deployment` compares all Go with Rust History. Keep Go Frontend, Matching
and the per-namespace Go worker. A versioned poll under Go History registers the
queue. Stop that poll without promoting the version. In the candidate, switch back
to Rust History and confirm INACTIVE again before resetting. The registration
poll and the deployment worker are distinct. The worker stays up through takeover.

Query `describe-version` with no run ID so it follows continue-as-new. A DRAINING
answer alone may reflect transient in-memory state. Require the new run to have a
predecessor that received `reactivate-version`. Check TemporalChangeVersion upserts
in the latest parent and version histories, the workflow queue's deployment data
in Matching and the parent's `describe-deployment` summary. The summary map uses
the v0.31 dot separator even though the workflow ID uses colons.

- 51651897030 at 861e37e5 passed on Go but failed before reset after Rust takeover.
  Both fresh deployment workflows returned UNIMPLEMENTED for a workflow task command.
  The old error did not identify the exact command. Both workflows call GetVersion
  on fresh runs and the old History lacked search attribute upserts.
- With c5fa2467's upsert support, 51653190163 passed the live transition. The
  stronger 51655070869 at befedb46 also passed. Rust History PID 10753 handled
  the reset. The signaled version run 01a2a99c-0797-7ed3-a514-7fd074363b78
  continued to d5d59ce0-e313-4b42-85fc-257a7befb85c. Both implementations reported
  DRAINING in the latest version and parent and in Matching at revision 1.

This checks the deployment worker's reaction to the reset. It does not test
a Rust deployment worker or task completion by a pinned application worker.

Full CI 51654999130 passed all eight standard service combinations at befedb46.
The live scenario is a separate focused dispatch with only History varied.
