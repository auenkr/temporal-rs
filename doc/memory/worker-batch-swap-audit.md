# Worker batch takeover: completion boundary and M7 picks

Source audit of `5c6c7f795` while Actions `52220827273` job `161486124663`
was running. This is not a result for that run or the M7 integration tree.

An accepted attempt-one completion cannot satisfy the swap checks. After
the first process exits, Describe must still return one pending activity on
attempt one with the original identity and a nonempty partial checkpoint.
Even if a completion arrives after Describe, the recorded activity start
must be attempt two on the replacement, with the final workflow task on
that owner. A fresh PID and executable are checked. The first observed
namespace list after the cut must carry the saved token, not an empty one.

Target effects are different from activity completion. Heartbeats can lag
successful signals. All 15 targets might already have received their signal
before a crash, with retries deduplicated by request ID. The final histories
prove exactly one recorded signal per target, not which Worker first signaled
each one or exactly-once transport. Do not infer new target writes by the
replacement from cursor recovery alone. To require that stronger property,
hold one known target's signal before acceptance until the first process
exits, confirm zero events for it during the outage, then release only the
replacement's request and check its single durable signal.

M7 `t3/system-worker-integration` at `44f759540` already has the decoder,
comparison and notes as `e15cd8b36`, `4ce0fefe4`, `59a42bc48`. Do not pick
their originals again. The CLI fixture matches the pre-swap base and the
two-item Rust page setting remains available. After verification take the
isolated live fixture delta only, retaining any later M7 lifecycle tests.
The existing CLI matrix still calls the same-owner wrapper. Only the
isolated job enables the cross-owner test and Go overlay. No registration
or lifecycle wiring is needed.
