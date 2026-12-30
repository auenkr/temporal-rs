# Saved HTTP history polls with fixed Go or Rust History

## Four-arm procedure

Use the [open workflow fixture](frontend-gateway-poll.md) on disposable
Actions PostgreSQL databases. Set EVALS_SCENARIO=frontend_gateway,
GATEWAY_HISTORY_SWAP=true, GATEWAY_HISTORY_POLL=true and
DYNAMIC_CONFIG=config/history-mutable-poll.yaml. Keep Go Matching fixed.
For each HISTORY_IMPL of go and rust, run FRONTEND_IMPL=go followed by
FRONTEND_IMPL=rust on separate databases. Isolate RESULTS per History
implementation so the paired Go snapshot is retained for each pair.
The system Worker stops before HTTP requests. The fixture verifies the
selected History executable and Go Matching at setup and after each
Frontend replacement. Their PIDs must remain stable.

Each arm runs the closed workflow control and then a separate open run.
The open run captures a full and a close-only opaque cursor before
replacement. Both cursors are resubmitted to the successor on fresh
connections. The strict gates compare the HTTP prefix, all signals,
termination and post-closure replay with the SDK. No cursor crosses a
database or History process boundary.

## Timing interpretation

Measure independent open-workflow snapshots before and after the swap
while the workflow has exactly its two initial events. The SDK request
leaves WaitNewEvent at false and the HTTP query omits waitNewEvent.
The full response must contain the same two events. The close-only
response must have neither events nor a continuation. Record elapsed
milliseconds separately from explicit waitNewEvent=true requests.
The HTTP long-poll expiration control must return an empty event set
and a continuation before the swap. The configured interval is four
seconds. These single-run observations are functional checks. They do not establish
latency benchmarks.

## Pre-fix comparison

[Actions 52633083390](https://github.com/auenkr/temporal-rs/actions/runs/52633083390)
at 903ab9c92 passed the four saved-cursor comparisons. [Artifact 18191603858](https://github.com/auenkr/temporal-rs/actions/runs/52633083390/artifacts/18191603858)
retains both reports and traces per History implementation. Durations
below are milliseconds before and after replacement, respectively.

| History | Frontend swap | Fresh close HTTP | Fresh close SDK | HTTP wait=true expiry |
| --- | --- | --- | --- | --- |
| Go | Go → Rust | 4001 / 4004 | 4001 / 4005 | 4002 |
| Go | Rust → Go | 4004 / 4001 | 4004 / 4001 | 4006 |
| Rust | Go → Rust | 2 / 4 | 2 / 4 | 4004 |
| Rust | Rust → Go | 4 / 2 | 4 / 2 | 4006 |

Both old polls ended in EOF in every arm. After restoring the exact
pre-swap cursor on fresh connections, the first signal woke the full
poll. Six more signals advanced the open history to nine events while
close-only stayed pending. Termination returned exactly one terminal
event to both polls. Each complete sequence matched all ten SDK events.
Post-closure replay returned eight full events and one close event.
The four previous closed controls and paired gateway snapshots passed.

The fresh close-only timing difference tracks History across both
Frontends. Pinned Go initializes queryNextEventID to EndEventID for a
fresh close-only request. The Rust engine previously waited only when
wait_new_event was true. Run 52633083390 collected timing without a
parity assertion, so its success does not imply matching fresh reads.

## Fresh close-only correction

In rust/crates/temporal-history/src/engine/history.rs a running workflow
now enters the existing notification wait when the request is fresh and
close-only, even when wait_new_event is false. The loop still uses the
configured namespace timeout and caller deadline. It registers the
notifier before releasing the workflow lease and reuses the same deadline
across notifications. A signal leaves the close-only read waiting.
Explicit long polls keep their previous continuation behavior. Fresh
close-only reads without the flag return no token on expiry. A supplied
token with waiting disabled does not enter the new branch.

To exercise the timing and concurrent termination checks add
GATEWAY_HISTORY_FRESH_CLOSE=true to the four-arm procedure above. The
fixture allows three to seven seconds for the four-second profile and
requires fresh full reads to finish in under three seconds. Before and
after replacement, both the omitted and explicit false HTTP requests
must match the SDK full history or yield an empty close-only response,
with no token in either case.

After each replacement two additional close-only HTTP requests start
without a token, one with waitNewEvent omitted and one with false.
Both must stay pending through seven signals and then return the same
terminal history as the saved close poll with no continuation. The
saved close poll is independently checked against the final SDK event.
The wake measurement includes the termination RPC and collection of
the four concurrent HTTP results.

## Verification after correction

[Actions 52635551442](https://github.com/auenkr/temporal-rs/actions/runs/52635551442)
at 195d9bc16 passed all four arms and formatting.
[Artifact 18192977705](https://github.com/auenkr/temporal-rs/actions/runs/52635551442/artifacts/18192977705)
contains the traces, snapshots and reports by History implementation.
Times are milliseconds. Each pair shows the original and successor
Frontend measurements for a fresh open close-only request.

| History | Frontend swap | HTTP omitted | HTTP false | SDK | Termination to collection |
| --- | --- | --- | --- | --- | --- |
| Go | Go → Rust | 4001 / 4006 | 4002 / 4006 | 4001 / 4005 | 11 |
| Go | Rust → Go | 4005 / 4002 | 4005 / 4001 | 4005 / 4002 | 9 |
| Rust | Go → Rust | 4004 / 4007 | 4005 / 4007 | 4005 / 4007 | 17 |
| Rust | Rust → Go | 4008 / 4005 | 4007 / 4005 | 4008 / 4004 | 10 |

All 16 fresh HTTP close-only expiry responses were empty and tokenless.
Full HTTP reads took 2–9 ms. Each of the eight fresh reads held through
signals returned the SDK termination event alone with no continuation.
All saved polls matched the ten-event SDK histories and the 8/1 replays.
The original sockets ended with EOF. The previous closed workflow controls
and gateway comparisons also passed. Only the four-second timeout profile
was exercised here.

The baseline evaluation and evidence are 6cd5ffbc7 and 44df7bc3e above
8436ffbcc. The runtime fix is bed6767d0 and its regression is f43956afe.
Temporary workflows were removed after dispatch.
