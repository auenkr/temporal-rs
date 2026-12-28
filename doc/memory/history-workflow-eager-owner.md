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
a fixture correction, not evidence of Rust divergence.

Corrected Actions run `52175232180` at `8d214565c34f6ddc055071a7842b7687e9aa5ab0`
passed job `161339539250`, artifact `18002062995`. Go→Go, Rust→Go and
Go→Rust each logged `recovered original token attempt=1 duplicate=NotFound backlog=0`
exactly once. In all three cases the replacement recovered the stored grant
and accepted the original worker's completion. No production change was
needed. Rust→Rust was not exercised; the backlog check is a final snapshot.

M2: on `ff79cb84c` or equivalent workflow eager support, pick `1fba71447`
then `8d214565c` together. Preserve the `history_eager_owner` selector and
three direction gates in the shared History workflow. This is independent
of the mixed-grant and same-task cancellation fixtures.
