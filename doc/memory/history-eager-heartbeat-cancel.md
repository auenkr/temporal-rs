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
completion selector. Actions verification pending.
