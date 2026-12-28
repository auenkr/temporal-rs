# WaitCatchup cancellation and dedicated sharded dispatch

Base c9a49c916. [Actions 52310242919, job 161778777781](https://github.com/auenkr/temporal-rs/actions/runs/52310242919/job/161778777781)
passed at 41fd65087035c6c616d7d386c479d4959509bb6b with pinned Go
6f1263af4e13f70502187053004d4680d582e043.
[Artifact 18054619931](https://github.com/auenkr/temporal-rs/actions/runs/52310242919/artifacts/18054619931)
contains eight interruption and sharded histories plus 68 prior cases.
The evidence commit retains the runner's Go formatting.

## What changed

[First control](https://github.com/auenkr/temporal-rs/actions/runs/52306390259)
disproved the initial expectation of an activity cancellation acknowledgement
when waiting for the sharded result. A canceled History read propagates
a retryable application failure with type Canceled and message
`context canceled`. Pinned Go also records a heartbeat without details.
The Rust provider now matches both.

[Intermediate comparison](https://github.com/auenkr/temporal-rs/actions/runs/52308057715)
passed the initial event checks but exposed extra Rust progress reads.
Go made two reads on each cancellation path. Rust made nine on default
and five on sharded while waiting for throttled heartbeat feedback.
The remote activity runtime now offers a detail-free heartbeat that awaits
the server response in the main activity task. WaitCatchup uses it before
reading again. Ordinary heartbeat throttling remains in place. The final
checker enforces the exact read sequence and previous retry failure.

## Verified behavior

Both owners use the default catchup workflow for default cancellation.
A separate Go SDK workflow dispatches ShardedWaitCatchup with eager delivery
disabled and WaitForCancellation enabled on the dedicated sharded queue.
The control invokes the actual embedded pinned sharded activity. Every
intervention follows a pending first attempt with verified owner, heartbeat
timestamp, nil details and two progress reads after one target snapshot.

| Case | Outcome on both owners |
| --- | --- |
| Sharded success | Seven polls, one attempt, one completion across the five-second heartbeat timeout. |
| Default cancellation | One activity cancel request, canceled lifecycle event, canceled workflow, no further progress reads. |
| Sharded cancellation | One cancel request, linked failed activity with the exact Canceled application error, failed driver workflow and no further progress reads. |
| Worker stop | No reads while stopped. Attempt two on a replacement reports the same prior Canceled failure, reads one fresh target snapshot and one progress sample, then completes once. |

Go stops its dedicated SDK worker. Rust stops the isolated service with
SIGTERM and verifies the replacement executable and PID change from 6156
to 7655. The default workflow closes without waiting for an activity terminal
event. The sharded driver deliberately waits so the History error is visible.
This comparison uses controlled loopback progress, disposable PostgreSQL and
the existing opt-in migration gates. No production startup, replication or
handover was enabled. It does not cover abrupt process loss, network stalls
or all users of the shared activity runtime.
