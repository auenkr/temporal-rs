# Asynchronous unversioned ramp propagation

Use the net wip/dec29-deployment-async delta over c921f9ee9 (synchronous parent fixture). The deployment-batch manual workflow selects the new cases with asynchronous=true. The default retains the nine synchronous cases.

## Reachable path

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 service/worker/workerdeployment/workflow.go routes an unversioned ramp through the current version in handleSetRampingVersion. At VersionDataRevisionNumber the parent increments the routing revision and calls SyncWorkerDeploymentVersion with a deterministic request ID. activities.go and client.go send the embedded update to sync-version-state. The fixture feeds that captured update into the real VersionWorkflow in version_workflow.go. The existing current status leaves the version data revision at 4 while the routing revision moves from 7 to 8.

The parent publishes on successful activity reply. Set, percentage change and clear retain both tracked revisions. An identity-only change skips the sync. Terminal sync failure leaves only revision 7, the old token and no memo write. Revision 1 with side-effect request IDs, compute-managed versions, replacement of a versioned prior ramp and missing current summaries stay outside this extension.

The version workflow snapshots sorted families and types, writes all batches, then checks only returned maxima. A failed first write allows the second write and only its check. A failed first check skips the next check. Both failures and empty discovery still signal propagation-complete before continue-as-new. With zero batch size Go flushes writes on equality and starts a new check on greater-than-or-equal. Three families therefore yield one write, an empty check and three singleton checks. Rust now matches both rules.

## Evidence and limits

[Capture 52557898641](https://github.com/auenkr/temporal-rs/actions/runs/52557898641) at d325d7b3c produced ten Go histories and replayed them successfully, artifact 18160243517. Rust matched all five parent cases but cold task version_batches-5 exposed an absent external signal header where the Go SDK sent an empty one. The shared Context::signal_workflow now emits a present empty header. Other callers including migration inherit this change and were not separately exercised.

[Replay 52558909547](https://github.com/auenkr/temporal-rs/actions/runs/52558909547) at 15cdcd8d0 used those same Go histories and replies. Artifact 18160851752 contains the passing Rust replay and 148 ordered commands across 44 cold tasks in ten cases. The comparison preserves signal headers, control IDs, update outcomes, retry options and continued state. Protobuf maps in checks and version continuation are decoded with payload metadata retained. Existing change-version ordering and parent failure comparisons are unchanged.

The WorkflowService, activity outcomes and external signal acknowledgements are synthetic. No live Matching updates, actual cross-workflow delivery, stock activation or deployment were attempted. The build exercised the isolated workflow registry. No startup or namespace guards changed.
