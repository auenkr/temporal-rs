# Second History replacement after eager heartbeat retry pickup

Base `33ea9a459`. Earlier replacements preceded heartbeat timeout or occurred
during retry backoff. `history_eager_retry_started` instead crashes History
again after Matching delivers attempt two, before either token is submitted.
The first attempt is eager; the retry is not. Frontend, Matching and Worker
remain Go. Only Go→Go→Go, Rust→Go→Rust and Go→Rust→Go are selected.

With History down, require the persisted start, token clock, original schedule,
checkpoint and heartbeat timeout cause. Require a fresh History process to
describe the started retry without changing its SQL bytes before the next
heartbeat deadline. Reject the stale eager token, complete with the already
issued retry token, reject its duplicate and require one linked terminal
completion. This does not test mixed grants or Rust→Rust→Rust.

Actions `52185763118` at `f58e49be391d241d78b30e9123549ea287185eb8`
passed job `161373556762`, artifact `18007306081`. Each of `go->go->go`,
`rust->go->rust` and `go->rust->go` emitted exactly one `eager started`
marker with `recovered checkpoint timeout=Heartbeat attempt=2 stale=NotFound duplicate=NotFound terminal=1`.
No production changes were needed.

M2: pick `f58e49be3` after `8cef2ab5f` or equivalent, then this evidence
note. Keep the backoff selector and its marker separate: this run verified
only the second replacement after pickup.
