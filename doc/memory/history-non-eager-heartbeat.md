# Non-eager retryable heartbeat admission

Independent probe from `d008686d6` with Go pinned at
`6f1263af4e13f70502187053004d4680d582e043`. Existing timeout cases request
eager execution; the Frontend options case sets a heartbeat only after
creation with maximum attempts one. Neither covers this admission guard.

Require non-eager scheduling and Matching pickup with stamp one for two
controls: one attempt with heartbeat, two attempts without heartbeat.
Complete each on its own queue. Then require two attempts with heartbeat,
using the same checkpoint, retry delivery and exhaustion assertions as the
eager pair. Rejection is a failure, not a passing expected-error test.
This does not test delayed starts, callbacks or links.

Run `52125502658` at `f63fc87b3`: Go job `161179991534` emitted all three
exact admission/pickup markers and the heartbeat retry exhaustion marker.
The aggregate grep also counted three `non-eager start response` progress
lines. Restrict the count to `^non-eager attempts=` without changing the
three exact assertions or the exhaustion gate. Rust job `161179991875`
passed the two controls and returned Unimplemented for two attempts with
heartbeat. The independent corrected control is `52126330706` at `a8c7e71c6`.

The fix removes the heartbeat admission restriction while retaining callback,
link and start-delay restrictions. Pinned Go `applyStarted` in
`chasm/lib/activity/statemachine.go` arms start-to-close and heartbeat timers
on Matching pickup. Mirror this on nonduplicate pickup, allow heartbeat
renewal, and validate expiration with phase, stamp and deadline rather than
eager origin. The focused Rust test delays pickup beyond one heartbeat window,
replays pickup, renews, rejects the original wake and schedules one retry at
the renewed deadline. The paired comparison keeps the corrected controls
unchanged. Corrected baseline `52126330706` passed Go and failed Rust
(`161182638971`, Unimplemented). Both Go and Rust History passed `52128199725`
at `1b32d3b12`. On the timeout retry base `d008686d6`, pick `38ad53006`
for production and its focused test. The workflow trigger is not required.
This establishes same-owner behavior. Renewal takeover `52128976557` at
`442e3110d` also passed both directions (Go to Rust and Rust to Go). The
fixture swaps after Matching pickup, renews with the original token, checks
the checkpoint beyond the original deadline and requires retry and exhaustion.
It does not prove a stale physical timer ran. No additional Rust pick: layer
the `442e3110d` fixture on `f63fc87b3` and `a8c7e71c6` if importing tests,
preserving other workflow selectors. Passive `import_standalone` timer
creation belongs to promotion work. Pre-pickup timeout `52129648294` is
independent.
