# Follow-ups from 4c4ff3482

Keep the tested per-host revision frozen. These two branches start directly from that revision and are independent.

- Worker `wip/dec29-landing-worker` takes `00b930f61` for [global registration checks](worker-global-registration.md), then `4033feaba` for the two-file parent factory extraction from `116bfa5da`. The source patch conflicted at module registration and identity selection. Both validators still run before polling. Only the parent queue delegates its options to the factory, with the membership address and all four dynamic limits. Global per-host queues retain the OS hostname. [The isolated harness](https://github.com/auenkr/temporal-rs/actions/runs/52548328671) processed the original system signal with Go History. This does not enable stock polling or prove unrelayed delivery in a production server.
- History `wip/dec29-landing-history` takes `e4eba75cb` for reverse and raw pagination tests and evidence only. [The synthetic-store checks](https://github.com/auenkr/temporal-rs/actions/runs/52508976936) distinguish reverse full pages from legitimate empty Admin raw pages with advancing tokens. No runtime or workflow change is needed.

Neither follow-up has full combined CI evidence. Treat a single poller row on one machine as potentially coalesced across processes.

## Focused composition check

Test-only follow-up `1baa174b7` applies both validators to the same per-host queue sets with the parent disabled and enabled at two membership addresses. [Job 162593716565](https://github.com/auenkr/temporal-rs/actions/runs/52551204325/job/162593716565) ran on `a52d10e1b` with only disposable workflow changes above that test. All nine selected Rust tests passed, 88 were filtered out, the registration manifest matched pinned Go, and the server compiled with eval-migration-catchup. The identity controls require the hostname for global queues and the advertised address for parent-close. [Artifact 18157343086](https://github.com/auenkr/temporal-rs/actions/runs/52551204325/artifacts/18157343086) retains the comparison. No live polling occurred. The temporary trigger was retired and is absent from the evidence branch.

## Reserved files

Leave CI, Evals, production-matrix.sh and plan.md to the CI owner. Neither follow-up changes them. At inspection, no uncommitted edits to those paths appeared in ten local worktrees. The frozen candidate already differed from main in the first three. Earlier wip/dec29-child-* branches carry Evals and production matrix changes. The older wip/dec29-6d9c48-exit and wip/dec29-6d9c48-sql-report branches also carry Evals changes. Avoid importing those branches wholesale. This audit covers visible Git history and local worktrees only.
