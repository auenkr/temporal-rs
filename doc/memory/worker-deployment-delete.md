# Scoped deployment version deletion

Take the cumulative delta from `b4d3a0548` to `wip/dec29-deployment-delete`. The server's batch manager binds version and controller deletion only when `TEMPORAL_WORKER_DEPLOYMENT_DELETE_EVAL` names the same dedicated `evals-deployment-*` namespace as both batch and live deployment registration. The selector cannot start a Worker. Stock, mock and registration-only scopes gain no deletion handlers.

The version-specific enhanced Matching lookup now lives in deployment/workflow/pollers.rs. Both the SDK and the server use it to check workflow, activity and Nexus pollers before deleting a controller and forgetting a version. The existing History handlers send updates within the scoped namespace. A missing controller is a successful no-op.

## Paired evidence

[Actions 52582500625, job 162702785161](https://github.com/auenkr/temporal-rs/actions/runs/52582500625/job/162702785161) passed on `06dcf91e7`. [Artifact 18172850240](https://github.com/auenkr/temporal-rs/actions/runs/52582500625/artifacts/18172850240) contains logs, normalized outcomes and the formatting patch applied in the follow-up. Go pin `6f1263af4e13f70502187053004d4680d582e043` supplied Frontend, History and Matching. The two server Workers ran separately on disposable PostgreSQL databases.

* Before promotion, deleting the polled inactive version failed with the active pollers reason. Both queue families remained inactive. After promotion, deletion failed with the current or ramping reason.
* The test submitted Matching's registration update directly for two never-polled families and verified each version existed in Matching and the parent. One had no controller. The other had a live Go controller on a separate SDK queue.
* Both spare version workflows completed, the attached controller completed, and both entries disappeared from the parent and Matching. Final version histories included the poller check, controller deletion and Matching sync without failed activity or workflow tasks. Both live families retained current revision one.

This checks workflow updates, not public deletion RPCs. Live negative coverage uses workflow pollers only. Drainage, retry after interruption, controller provisioning and stock deployment activation remain separate. No namespace deletion is involved.

The controller restart pick `f2ffd4aaf` is independent. When combining, preserve both workflow flags, both Go fixture files, both log assertions, and include provider, controller and deletion lines in the outcome diff. Keep the controller status binding alongside routing and poller registration. Combined execution was not part of this run.
