# ResetStickyTaskQueue across History takeover

Go 6f1263af's `service/history/api/resetstickytaskqueue` returns Noop after
clearing the cached sticky name and timeout. This does not flush the execution.
The existing frontend config probe checks forwarding, and matching_query checks
sticky query fallback, not this direct History cache-versus-storage contract.

`History sticky reset takeover` runs raw workflow tasks on unique queues with
Go Frontend, Matching and Worker. Use GetMutableState, not DescribeMutableState's
default force reload, between ResetStickyTaskQueue and the next signal. Check
explicit and current-run resets, namespace errors and closed-run NotFound.
The SQL record version, next event and encoded execution info must not change
on reset. After swapping only History, a signal must reach the persisted sticky
queue with partial replay. Rebind, reset again, then require full replay on the
normal queue. The 15-second poll budget is below the 30-second sticky timeout;
reject retries and require the triggering signal in each replay.

Mixed directions are Rust -> Go then Go -> Rust; the control is Go -> Go twice.
The artifact is `history-sticky-reset`. Session-worker bindings are not exercised.
The fixture is stacked on 4cce1c28; integrate its delta after the mutable poll
branch, not as an independent copy of the shared paired workflow. Actions results
are pending.
