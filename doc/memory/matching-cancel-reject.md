# Canceling a poll after History rejects a start

[Actions 52534635174](https://github.com/auenkr/temporal-rs/actions/runs/52534635174/job/162536611761)
passed all 16 cases on 2026-12-29 at `2085f6f02c37bc59f95a623297409dadb785b5db`.
Go/Go, Go/Rust, Rust/Go and Rust/Rust (root first) each passed both
cancellation paths for workflow and activity tasks. All 16 original polls
re-registered after rejection and returned empty on cancellation. Replay
left zero outstanding polls. Workflow histories had three events and
activity histories six. No further runtime change was needed.
[Artifact 18150612299](https://github.com/auenkr/temporal-rs/actions/runs/52534635174/artifacts/18150612299)
retains the histories, timestamps and logs for seven days. Only the
branch-specific push trigger was removed after verification.

The [successful-start comparison](matching-cancel-arrival.md) established
that a matched root poll leaves the cancellation registries while History
records its start. A rejected task can send the same Matching RPC back
into the partition wait. The [manual rejection workflow](../../.github/workflows/matching-cancel-reject.yml)
covers that second registration without modifying Matching.

The [Go History overlay](../../evals/scripts/matching-reject-overlay.py)
holds the first start before calling the engine. The probe checks workflow,
run and scheduled event IDs and terminates the execution through Frontend.
The overlay releases the original request to the real engine and observes
the typed NotFound with message `workflow execution already completed`.
It passes the result through unchanged. The [probe](../../evals/internal/scenarios/matching_cancel_reject.go)
requires a newer root poller access time after release and checks the
original poll is still pending. It never issues a second client poll.

- Direct polls receive CancelOutstandingPoll with the original poller ID
  while History is blocked and again after re-registration. Only the latter
  should end the poll. Poller history remains until worker shutdown.
- Forwarded polls originate at child 1. Root history and the queue-specific
  forwarding metric establish the second hop. After rejection the root
  shutdown must cancel two registrations, clear both histories and return
  zero on replay.

Both paths require empty successful poll replies. The public history must
end at termination immediately after the workflow or activity schedule.
This tests closed executions, without simulating transient History errors,
caller disconnects or peer loss.
