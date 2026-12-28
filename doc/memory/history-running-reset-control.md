# Pending reset integration controls

The heartbeat fixture at f150837d4 matches the running reset fixture in
3226fdda1. Use the reconciled version once. Actions 52150240733 passed
all eight clear/retain owner pairs with maximum attempts one. In
52148093907 with maximum attempts two, four Go-origin cases passed and
four Rust-origin cases failed. Rust retryable heartbeat start remains
guarded. Neither result establishes termination during pending reset.

Go→Go clear control 52284970182, job 161694085790 at 5a1c4fe0c,
failed strict equality against the pre-replay snapshot. Same-ID replay
first changed the CHASM root last update transition from 6 to 7. Root
data stayed identical. Distinct-ID rejection, stale completion and the
final poll retained 7. Compare replay metadata separately before using
the post-replay snapshot for subsequent no-write checks. This Go control
alone establishes no Rust divergence. Hold the termination fixture.

## Follow-up on 2debe145455b0309fc8add3e65c12b8eae8372c9

Actions 52286280702 supersedes the diagnostic hold for this source
revision. All eight clear and retain cases passed across all four owner
pairs. Replay advances only root metadata, from 3 to 4 for pending reset
and 6 to 7 for termination. Data and children remain unchanged. This
result covers the isolated branch and does not verify a combined pick
or two-attempt Rust-origin heartbeat starts.
