# Synchronous deployment ramp batches

Take the net wip/dec29-deployment-batch delta over 4c4ff3482, including the final formatting and manual comparison workflow. No dependency on the separate legacy activity adapter. The original deployment-parent workflow is unchanged in the net diff.

## Pinned path

Go 6f1263af4e13f70502187053004d4680d582e043 service/worker/workerdeployment/fx.go registers the deployment and version workflows plus Activities and VersionActivities on the per-namespace queue. In workflow.go the set-ramping-version update revalidates under the lock. Versions before AsyncSetCurrentAndRamping use syncUnversionedRamp to set or clear unversioned traffic. The workflow calls DescribeVersionFromWorkerDeployment, SyncDeploymentVersionUserDataFromWorkerDeployment and CheckUnversionedRampUserDataPropagation. The separately registered SyncUnversionedRamp activity has a different request shape. Async versions instead sync through the current version workflow.

The Rust parent now handles revision zero when current is versioned and the previous and requested ramp are empty or unversioned. It groups by family in sorted order, retains type order and duplicates, and splits on the persisted positive family limit. A zero limit sends one batch. Each nonempty version map requires a propagation check before the next batch. The workflow publishes routing, conflict token, identity and memo after success. Percentage-only updates retain ramp start time. Clearing removes the ramp timestamp from Matching data. Existing manager, deletion and conflict checks remain. The read adapter lives in workflow/reads.rs and the Matching adapters in workflow/propagation.rs. Combining these with all other providers on a shared queue remains gated.

## Evidence

[Actions 52555448442](https://github.com/auenkr/temporal-rs/actions/runs/52555448442) passed on ad96052c0. [Artifact 18160340831](https://github.com/auenkr/temporal-rs/actions/runs/52555448442/artifacts/18160340831) retains synthetic closed histories and task, Go response and Rust response files. The runner formatted both fixtures and the Rust implementation. Use the manual deployment-batch workflow to run these cases separately.

Nine pinned Go parent histories passed both replayers. The Rust cold-start comparison matched 109 commands over 49 tasks, including update acceptance and outcomes, activity input, retry options, timestamps, memo and continued state. Propagation maps are compared as decoded protobufs with metadata retained. Existing search-attribute normalization and failure comparison are unchanged.

| Case | Workflow tasks | Observation |
|---|---:|---|
| Set, percentage change, clear | 7 each | Three families in two batches, two waits, repeated type retained |
| Empty discovery | 3 | No writes or waits |
| Zero batch size | 5 | One write and wait |
| Empty first version map | 6 | Only the second batch waits |
| Describe failure | 3 | No sync |
| Second sync failure | 6 | No second wait |
| First wait failure | 5 | No second sync |

All three failures retained the previous routing and conflict token without a new memo. The Rust scope control also checked deleted and manager-controlled state, async revisions, versioned prior ramps and an unversioned current. No live Matching writes, external reconciliation after partial writes, versioned ramp demotion, asynchronous ramp handling, or shared Worker activation were exercised. Activity results came from the disposable Go WorkflowService fixture.
