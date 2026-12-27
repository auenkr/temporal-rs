# Workflow eager activity: original worker after History replacement

Base `ff79cb84c`. Earlier workflow eager peers measured inline and fallback
delivery, not owner replacement. The standalone CHASM heartbeat takeover
covered timeout and rejected late completion, not this success path.

`history_eager_owner` uses one unversioned inline activity, no activity
poller and unchanged Go peers. Go→Go runs before the Rust build. The Rust
leg runs Rust→Go then Go→Rust on distinct workflows. Kill History after
grant, decode the persisted activity and compare its start clock with the
original token. Require a new History PID/binary, unchanged peer PIDs,
started pending state and unchanged activity bytes before completion.
Complete with the original token, reject its duplicate, verify event links,
payload, workflow result, one schedule/start/completion, no remaining activity
row and zero Matching backlog at the final observation. No partial grant,
same-task cancellation, standalone activity or strict PEERS credit.

Run `52174545112`, job `161337296001`, artifact `18000929415` stopped on
the Go→Go duplicate assertion after original completion. Pinned Go
`service/history/api/respondactivitytaskcompleted/api.go:87` returns
`consts.ErrActivityTaskNotFound`, a `serviceerror.NewNotFound` defined in
`service/history/consts/const.go:45`. The SDK exposes a typed service error,
not the raw gRPC status expected by the first fixture. Require the concrete
NotFound type, converted NotFound code and exact pinned message. This is
a fixture correction, not evidence of Rust divergence. Rerun pending.
