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
three exact assertions or the exhaustion gate. Rust result and corrected
comparison pending. Admission alone cannot establish timer support:
the candidate also gates pickup timer generation, renewal and expiry on
`eager_execution_accepted`. No production edits in this probe.
