# Mixed SQL scanner recovery on SIGTERM

[Run 52583256874](https://github.com/auenkr/temporal-rs/actions/runs/52583256874/job/162705406001)
passed at 084fb3ce2, artifact 18173500115. Apply the net change above
03faf7916, the [same-language fixture](worker-sql-scanner-inflight.md).
Only the two mixed arms ran. The retained manual workflow includes the
earlier controls.

Pinned Go 6f1263af4 normally uses temporal-system. The Actions-only Go
Worker overlay substitutes a client for the same disposable evals-scanners-
namespace as Rust. It checks loopback PostgreSQL and both database names.
The server build excludes the accelerated test scanner overlays. Frontend,
History and Matching use the unmodified pinned Go binary. Rust keeps its
per-host and scanner opt-ins, separate History inventory and stock guards.
For Go first, a bootstrap Rust Worker exits before namespace registration.
Both cases verify executable paths, membership, poller identities on both
queues and absence of stock scanner pollers.

| Outgoing → survivor | Attempt-one failure | Retry start | Completed history read |
| --- | --- | ---: | ---: |
| Rust 19619 → Go 19813 | retryable wrapError with canceled cause | 10.017 s | 80.055 s |
| Go 20898 → Rust 20959 | server heartbeat timeout | 310.134 s | 310.576 s |

The origin is the final observation of the blocked delete and attempt-one
heartbeat before SIGTERM. Retry start uses the activity started event time.
The second measurement includes execution and history retrieval. These
single observations are descriptive. They establish no deadline.

* Rust → Go run 01a2c30f-0306-7ec5-bb90-8d5b94037b02 shows the retry
  became visible after the initial backoff. The additional 70 seconds are
  consistent with the Go executor check and activity loop.
* Go → Rust run 01a2c310-582c-7595-996a-8c2efc75890c shows a five-minute
  heartbeat timeout plus initial backoff before Rust started. Less than a
  second elapsed between that event and reading completed history.

The previous failure followed the outgoing implementation in both mixed
and same-language cases. Both retained a five-minute heartbeat timeout,
10-second initial retry, 1.7 coefficient, five-minute maximum interval
and unlimited attempts. No runtime timing change was made.

All 48 expired rows and the live control remained after owner exit while
the lock was held. Each original workflow recorded one scheduled activity,
one visible start on attempt two by the survivor, one activity completion
and one workflow completion. The expired rows and queue disappeared, the
live task remained at range 7, both cron IDs stayed unchanged and a fresh
History probe passed. This tests interruption before the first delete
commits. Partial commits, hard crashes and multi-machine timing remain open.
