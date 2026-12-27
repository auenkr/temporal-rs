# Terminated BUFFER_ALL blocker across History takeover

Base `6b861e8d6` covered four real closes. `scheduler_completion.go` injected a terminated result but did not terminate the watched workflow. The fifth case calls SDK TerminateWorkflow against the exact blocker run after takeover. The close event retains the supplied reason and two details. The internal callback instead carries a failed operation with cause `operation terminated` and empty TerminatedFailureInfo, as in pinned Go `service/history/workflow/mutable_state_impl.go`. The test compares the retained failure protobuf before and after draining, not the raw transport envelope.

Actions `52152319075` at `9fca34d37`: pinned Go passed all five (161219.3 ms), mixed History rejected termination with `a write requiring the CHASM runtime`. The explicit termination API now prepares callback work before close. The new failure mapping is restricted to internal scheduler workflow completion, not updates or external destinations. `52154530702` stopped at formatting; `b2d04917a` applies the runner diff.

Actions `52155147954`, job `161274988995`, at `b2d04917a`: one pinned Go iteration 163399.5 ms, one Go → Rust → Go History iteration 172109.2 ms, Go peers. Terminated, Completed, Failed, Canceled and TimedOut each logged Succeeded attempt 1, no failure, exactly two ordered targets completed. Invoker state, legacy ownership and closed source checks passed. The unchanged 180 s budget leaves little mixed-lane margin; do not append retry-successor cases to this loop.

M2: take the two eval files from `9fca34d37` without its branch trigger, plus `35e2a1828` and formatting `b2d04917a`. No claim for deletion, reset, replacement termination or retry successors.
