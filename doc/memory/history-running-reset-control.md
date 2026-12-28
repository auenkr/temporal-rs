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

## Two-attempt heartbeat follow-up

Actions 52156689072 passed all 12 jobs on 36957f7cd68acc1ed44db626878860d00b8dccc3
with evidence at e7388fe9d. This supersedes the earlier Rust-origin start
failure for that source. All owner pairs covered reset-heartbeat-two-clear,
reset-heartbeat-two-retain and heartbeat-exhaust. Ordinary timeout retained
the prior timeout as Cause. Restart and duplicate timer preserved 2/2/1
before replacement pickup advanced the SQL stamps to 2/2/2.

For the next combined reset comparison retain the three selectors and
reset override. The f150837d4..e7388fe9d Rust patch conflicts with M2 at
e586a4c0f, which already arms initial and replacement heartbeat timers,
chains the previous failure and includes b36ed88a8 passive timers and
empty Go RequestData handling. Reconcile with ce6f879d5 and the replay
changes through 2debe1454. The source run covers neither promotion nor
non-eager retryable starts and supplies no combined M2 result.
