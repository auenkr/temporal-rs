# History RPC evidence on one tested revision

## M2 integration snapshot: coverage unknown

Discovery run `52148323805`, job `161253125282`, at checker `a7fd60620` reported **0 compatible windows** for `962e527541c65470598d63ffd9f33c0238916ff4`. Missing: `HANDOFF`, `PEERS`, `SYNC`. No method tally was produced. Coverage is **unknown**, not zero successes or 79 unobserved calls.

At the December 27, 2026 coordinator API snapshot, this revision had exactly three runs. CI `52139820504` was still running with no artifacts yet. Successful `52139816801` supplied `history_eager_timeouts`; successful `52139799790` supplied four `history-import-*` artifacts (Go/Go, Rust/Rust and both mixed directions). Neither suite supplies a paired 79-method inventory. Do not rerun CI, eager timeout or import to fill these gaps.

For the next planned integrated checks, use the same full SHA for all three Evals windows with `frontend=go`, `history=rust`, `matching=go`, `worker=go`, `iterations=1`. Retain `history_handoff` with tracing off (baseline and legacy DLQ), `history_sync` with tracing off (enabled sync), and `all` with `history_trace=true` (peer scenarios). The peer trace switch is a dispatch input, not a `workflow_call` input on this revision. Do not enable it for the direct windows: the peer branch runs first and exits. Reuse existing matching runs before scheduling any missing windows; retain run IDs and feed only same-SHA results to the checker.

## Historical control

Control run `52148049301` at checker `6056e0160` passed for measured `68ee3ba3c`: 40 paired successes, 38 unobserved, one rejection-only, no unmatched-only methods. Inputs: handoff `52051242246`, sync `52051252090`, peers `52051266755`. These remain the manual strict-mode defaults.

Push verification now runs discovery on M2 `962e527541c65470598d63ffd9f33c0238916ff4`. Manual discovery takes `discover=true` and a full revision. It lists same-SHA runs, checks successful runs for compatible reports and writes `inputs.json` with missing windows. HANDOFF requires default and DLQ together; SYNC requires enabled SyncActivity OK; PEERS requires the peer inventory. Partial coverage applies only to reports found. With no compatible inputs, a successful scan emits no method tally. CI calling Evals without trace inputs is not a substitute for the three named runs.

`history-rpc-evidence.yml` reads existing Actions artifacts only. It does not launch a server, build, repeat suites or count fixture names as successful RPCs. The checker branch is based on M2 `962e52754`; **the default measured revision is different**: `68ee3ba3cefa0f70068e454047a03b6a1b0c14d7` has all four retained inventories documented in `history-wave2.md`. Its expected union is 40 paired successes, not the historical multi-revision 77. Do not label these results as coverage of integration CI `52139820504`.

For a new revision dispatch with its full SHA and three distinct successful Evals run IDs: `handoff` (`history_handoff`, default plus enabled DLQ), `sync` (`history_sync`, enabled SyncActivity) and `peers` (`all`, history_trace enabled). Use the same pinned Go and only swap History. Missing, expired, duplicate, oversized (>50 MB archive), wrong-revision or incomplete required inventories fail the check rather than silently reducing coverage. Uses the existing `history-baseline.py` and `history-peers.py` report formats and the artifact-reader pattern from `d3004da14`.

`history-rpc-evidence` contains `methods.tsv` (one row per pinned method) and `evidence.json` (run, artifact, report, test, scenario, caller and exact outcomes). The direct source only identifies a test window; peer rows identify individual scenarios. Success requires paired OK; errors remain visible alongside success. Without paired OK, asymmetric peer observations are unmatched, paired errors alone are rejection-only, and no rows is unobserved. None of these labels proves payload equality, complete branch coverage or the absence of successful tests outside these reports.
