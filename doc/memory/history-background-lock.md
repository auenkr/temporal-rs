# Background workflow lock contention

Base `2fe4bb86d`. The existing focused `race_termination` input now runs API and background_high on separate live scheduler blockers, 15 s RPC deadlines and the same 2 s database close hold. No five-case or sequential suite rerun.

Actions `52165647995` at `5c0e60783` reproduced the difference. Go rejected the background waiter after 504.0 ms with ResourceExhausted, `Workflow is busy.`, BusyWorkflow cause and Namespace scope. Rust waited 2023.4 ms and returned NotFound after close. Both API controls waited for close.

Pinned `service/history/workflow/cache/cache.go` applies the non-user budget only with a deadline and caller type other than API. Rust reads `history.cacheNonUserContextLockTimeout` at startup and scopes the limit to workflow-method dispatch. Only the cache semaphore wait is timed, not loading, persistence or the lock holder. Dropping a timed-out waiter releases its cache pin.

Actions `52168021666`, job `161316245118`, at `4ce4df27f`: Go 501.75 ms and Rust 503.83 ms with matching status, message and single typed detail. API losers got NotFound `workflow execution already completed` at 2011.68 and 2019.36 ms respectively. All four races checked the winning payload, one successful callback, unchanged history and callback through handback, and exactly two ordered target completions.

M2: take `5c0e60783` without branch trigger, then `4ce4df27f`. One race per caller per lane, default 500 ms setting, explicit run ID. No claim for custom values, shorter client deadlines, API deadline-tail reservation, or handlers outside `workflow_methods!`.
