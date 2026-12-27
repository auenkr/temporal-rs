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

Actions evidence pending. Admission alone cannot establish timer support:
the candidate also gates pickup timer generation, renewal and expiry on
`eager_execution_accepted`. No production edits in this probe.
