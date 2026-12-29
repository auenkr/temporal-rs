# HTTP history long polls during Frontend replacement

## Reproduction

Use the [closed history swap fixture](frontend-gateway-history.md) on
disposable Actions PostgreSQL with GATEWAY_HISTORY_SWAP=true and
GATEWAY_HISTORY_POLL=true. Set DYNAMIC_CONFIG=config/history-mutable-poll.yaml
for the Go History service's four-second long poll. The Frontends keep
the existing host restrictions. Run the Go arm first and the Rust arm
second on separate databases. Each repeats the closed control before
starting a separate unpolled workflow in gateway-pagination.

## Request sequence

* Request full history with waitNewEvent=true and maximumPageSize=100.
  Save the open prefix and opaque continuation. A separate close-only
  poll should expire with no events and its own nonempty continuation.
  Compare the open prefix and absence of a close event with nonwaiting
  requests via the SDK WorkflowService client.
* Send both cursors back to the original Frontend. Observe both HTTP
  writes through httptrace and require 200 ms without a result before
  stopping the process. Record the old responses separately. A transport
  interruption or a drained empty response can occur during shutdown.
  The observation window proves the client was waiting. It does not
  identify the instant the History server began waiting.
* Verify the replacement executable and unchanged History and Matching
  processes. Recheck both SDK views before writing anything. Resubmit
  the original opaque tokens using fresh HTTP connections. The client
  records digests and disables keep-alives for the long polls.
* After both requests are pending, send signal-0 and require a single
  signal and a continuation from the full poll. Send six additional
  signals and resume that continuation. Compare all open events with
  the SDK. Require the same close-only request to remain pending while
  the next full poll waits. Terminate the workflow.
* Both requests must return the same single terminal event and no
  continuation. Compare the assembled history to the full SDK iterator
  and the terminal event to its close-only iterator. Finally replay
  the two pre-swap cursors after closure. The full replay must return
  the exact remaining suffix and the close-only replay the terminal
  event. These independent replays are excluded from the assembled
  history.

Only the Frontend changes. This fixture covers explicit client resumption
with a fixed Go History service, a live store and a terminated workflow.
It makes no assumption that an HTTP socket migrates to a new process.

## Timing finding

[First run 52628045507](https://github.com/auenkr/temporal-rs/actions/runs/52628045507)
at 45fef64c8 failed in both directions. [Artifact 18191690687](https://github.com/auenkr/temporal-rs/actions/runs/52628045507/artifacts/18191690687)
retains the failure. Both old requests ended with EOF in each arm.
The successor returned the first signal and six additional events. The
fixture then issued an SDK close-only read before terminating. The HTTP
close poll was already finished by the next observation, over four seconds
after its write. The first fixture did not inspect that early response's
contents and did not reach closure.

The pinned Go History implementation in
go/service/history/api/getworkflowexecutionhistory/api.go uses EndEventID
for a fresh close-only query. GetOrPollWorkflowMutableState in
go/service/history/api/get_workflow_util.go can wait the full configured
interval even when the public request omits waitNewEvent. Keep both SDK
filters on either side of replacement before any signals. In the active
signal window check the full SDK history only and observe that the
original successor close-only HTTP request is still pending. Check both
SDK filters again at closure. No service deadline or retry was changed.

## Verified results

[Corrected run 52630552681](https://github.com/auenkr/temporal-rs/actions/runs/52630552681)
at bcaa75a57 passed both open workflows and both prior closed controls,
the gateway safeguards and formatting. [Artifact 18192255823](https://github.com/auenkr/temporal-rs/actions/runs/52630552681/artifacts/18192255823)
retains traces and reports. Fresh SDK close-only reads on open workflows
took 4001–4004 ms, confirming the timing issue. The initial HTTP close
polls returned empty with continuations after 4002 and 4005 ms.

| Direction | Open workflow run | Frontend replacement | History / Matching |
| --- | --- | --- | --- |
| Go to Rust | 01a2c408-4198-76c0-9dfd-903ba310833b | 21692 → 21803 | 21506 / 21489 |
| Rust to Go | 01a2c408-aeb6-7d65-88d8-6e121caae61b | 22251 → 22372 | 22052 / 22037 |

All four outstanding old requests ended in EOF. Both filters yielded
identical token bytes at the same open boundary in each arm. The digest
prefixes 6bbc18d21bd9c0f5 and bca87a973cf9e024 respectively matched on
the new connections. The filter on the request matters. Full history
advanced by one signal then six more, for nine SDK-matched open events
including the initial two. Close-only remained pending through all seven
signals. Termination woke both requests with one event and no continuation.
The complete sequence matched ten SDK events in order. Replaying the
saved cursors after closure returned eight full-history events and one
close-only event, both terminal.

Pick 6a04b7bfc and c71fffa93 together above 2fa6f7a1f. Both temporary
workflow dispatchers were removed. No production code changed.
