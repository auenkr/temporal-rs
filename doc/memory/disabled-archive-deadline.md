# Caller deadline during a disabled archive probe

The [prior handler matrix](disabled-archive-routing.md) returned a mocked
DeadlineExceeded error without consuming the caller's budget. This
[manual comparison](../../.github/workflows/archive-deadline.yml) uses
the [same Go gRPC client](../../evals/archive-routing/deadline-client.go.txt)
on loopback against the [Go](../../evals/archive-routing/deadline.go.txt)
and [Rust](../../rust/evals/archive-routing/deadline.rs) WorkflowService
handlers. Test modules and mock delays are installed only on disposable
Actions runners. No production server sources change.

Both use a first-page GetWorkflowExecutionHistory with an explicit run ID,
static archival disabled and an immediate live History mock. Each client
warms a single connection before the short calls. The mutable-state mock
is configured to take 1,200 ms. In Go it also listens for cancellation
and waits another 50 ms after cancellation to keep the server's error
from winning the race against the caller's own timer. This extra delay
starts only after cancellation. The client records its own context error
before calling cancel. An expired case requires DeadlineExceeded, an
expired caller context and no response. Every success requires an active
context, event 7, token live-next and archived=false.

The client has per-call deadlines and a 20-second process bound. The
fixture exercises real gRPC transport with mocked downstream calls. It
excludes production interceptor chains, persistence, real History retries
and network congestion. Each case runs once per language. Elapsed times
are observations from separate runners, not comparative benchmarks.

## Observations

[Run 52539906820](https://github.com/auenkr/temporal-rs/actions/runs/52539906820)
at `612a6fed038f2ff7c3edfc0f2d4eba7734d1684e` passed both characterization
jobs. The short non-skip call had a different public outcome.

| Caller budget | Skip archival | [Go job](https://github.com/auenkr/temporal-rs/actions/runs/52539906820/job/162554748707) | [Rust job](https://github.com/auenkr/temporal-rs/actions/runs/52539906820/job/162554749147) |
| --- | --- | --- | --- |
| 5 s warmup | true | OK 4.680 ms | OK 4.696 ms |
| 500 ms | true | OK 0.257 ms | OK 0.664 ms |
| 500 ms | false | DeadlineExceeded 501.070 ms | OK 40.704 ms |
| 5 s | false | OK 1201.120 ms | OK 40.950 ms |

Go made two probes. The short probe observed cancellation and its live
call received an already expired context. The long probe completed and
the live call succeeded. Rust made zero probes and all four live calls
succeeded. Both handlers attempted live History four times. The client
observed its own deadline expire only on Go's short non-skip call.

This establishes a caller-visible timing difference under injected delay.
All successful responses agreed on the checked fields. There is no evidence
of a different archive selection or payload. Preserve Rust's disabled-read
short circuit. Adding a redundant probe would introduce a timeout risk.
Skip archival is appropriate only if the caller intends a live-only read.

Seven-day artifacts with SHA-256 digests

* [Go 18151978838](https://github.com/auenkr/temporal-rs/actions/runs/52539906820/artifacts/18151978838)
  `65a3b9edf277e6781587ba13317de5245ffda7e483a6cbb5bfbc31019db3f7e0`
* [Rust 18153180601](https://github.com/auenkr/temporal-rs/actions/runs/52539906820/artifacts/18153180601)
  `52a3220bea88f3c83641bf5c5d71cc68844ce4f669481a89dd4d8426d3dd52c0`

On `446e9cba4` take `1fbec6b6c` and this note. Omit temporary trigger
and restoration commits. The workflow is manual-only.
