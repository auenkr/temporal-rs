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

Targeted Actions evidence pending. No production changes.
