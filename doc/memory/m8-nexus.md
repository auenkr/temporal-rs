# Standalone Nexus deadlines on History handoff

Base `6fab8aeb`, Go submodule `6f1263af4e13f70502187053004d4680d582e043`.
Run `evals.yml` with `scenario=nexus_standalone`, `iterations=1`, Rust
History and Go Frontend, Matching and Worker. The baseline uses Go throughout.

The Rust CHASM library already registered the three deadline handlers. History
rejected running standalone roots before reaching them. Dispatch persisted
logical deadlines through the live tree so the handler validates the current
operation status. Use UpdateCurrent for the running owner, not the historical
callback write mode. On closure, record execution close time and retention
deletion just as for a standalone completion.

Go starts an async operation with a 40s start-to-close deadline and 5m
schedule-to-close limit. The replacement must own History before the earliest
deadline. Check visibility and reject late completion before handing back;
otherwise Go might fire the timer itself. Go reads the timeout cause through
both the exact run and current pointer. Only start-to-close is exercised live;
this does not establish standalone invocation retries or cancellation delivery.

Run 51901764386 passed the Go baseline but the mixed setup raced Go endpoint
registration. Retry only the new queue's missing-name error for up to 10s,
keeping the original request ID. Do not retry completion assertions.

Actions run 51903101436 passed the all-Go baseline and Rust History handoff
at `8d84873dbd56bf2b0c38736b6ed3907c30b3909e` with the settings above.
