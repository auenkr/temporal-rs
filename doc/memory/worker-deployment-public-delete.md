# Public deployment version deletion

Incremental branch `wip/dec29-deployment-public` from `0cbea35bb`. Take the cumulative delta including manual-only workflow and runner formatting. No service or startup edits. The manual deployment provider workflow defaults to public deletion. Uncheck `public_delete` for the earlier direct-update comparison. Preserve controller checks separately when combining.

[Actions 52585480424, job 162713124889](https://github.com/auenkr/temporal-rs/actions/runs/52585480424/job/162713124889) passed on `e8d24c5b4`. [Artifact 18171044417](https://github.com/auenkr/temporal-rs/actions/runs/52585480424/artifacts/18171044417) directories name Worker first and Frontend second. All four Go and Rust combinations passed on separate disposable PostgreSQL databases with Go History and Matching pinned to `6f1263af4e13f70502187053004d4680d582e043`.

The fixture calls WorkflowService.DeleteWorkerDeploymentVersion with the structured deployment version, operator identity and default drainage checks. All seven normalized outcome lines matched Go/Go exactly.

* Before promotion, the inactive version with live pollers returned FailedPrecondition for active pollers. After promotion it returned FailedPrecondition for current or ramping. Both denials preserved a running version in its original chain and a parent entry.
* Two never-polled inactive versions registered through internal parent updates. Public deletion completed each version and the attached Go controller where present. Parent and Matching entries disappeared. Repeating the public request succeeded with the same closed version run ID and history length and no reappearing entries.
* Both live families retained current routing at revision one. The extra Rust deletion namespace selector and isolation checks remained in place.

This covers version deletion only. It does not exercise whole-deployment deletion, interrupted requests, legacy string input, drainage override, Rust History or Rust Matching. The controller restart scenario runs separately.
