# Eager heartbeat cancellation after History replacement

Base `0d499c99f`. The original worker holds a single inline workflow
activity token throughout. In `history_eager_heartbeat_cancel` heartbeat
before killing History, require persisted checkpoint, timestamp, start
clock and no cancellation. Recover unchanged activity bytes and pending
heartbeat details. Heartbeat again before signaling a later workflow task
to request cancellation. Require cancel flags false, false, true and no
pause or reset. Respond canceled with the original token and checkpoint;
check exact duplicate NotFound, schedule/start/request/cancel links, details,
identity, workflow result, activity removal and final empty Matching queue.

Go→Go control then Rust→Go and Go→Rust, pinned Go peers. Separate from
same-task cancellation, lost grants, standalone activities and the original
completion selector.

Actions `52176737769` at `009053d1844a0ec60a3bf0c9d18019ea32539ee3`
passed job `161344435582`, artifact `18002957329`. Go→Go, Rust→Go and
Go→Rust each logged `recovered checkpoint cancel=false,false,true canceled=1 duplicate=NotFound backlog=0`
exactly once. The original worker recovered its checkpoint, saw no premature
cancellation and completed cancellation using the original grant token.
No production change was required. Rust→Rust was not exercised, and the
backlog check is a final snapshot, not a continuous dispatch trace.

M2: pick `009053d18` after `0d499c99f` or equivalent eager-owner coverage.
Keep both selectors and their distinct markers in the shared workflow.
This run exercised the cancellation selector only.
