# Concurrent standalone activity Describe waiters

Actions `52168283244` at `70f5eabe` on `de452fa1a` passed with pinned Go `6f1263af4` and Rust History. No production change was needed. Rust's per-run notifier uses a separate subscription ID and channel per waiter; dropping a subscription removes only that ID.

After replacing History, three public Describe calls used independent request copies and the same unchanged token (2:6) issued by the previous owner. None returned during the first second. Canceling only waiter 0 returned gRPC Canceled with nil response. Both others remained pending for another second. One identical cancellation replay woke both with protobuf-equal responses within each job, original run, close time and outcome, count 8 and token 2:7. The former active also reached 2:7. No replay retries.

- Rust→Go, job `161317104997`: survivor 1 then 2 at 3.81 and 3.91 ms from replay submission.
- Go→Rust, job `161317105266`: survivor 2 then 1 at 55.71 and 56.23 ms.

Order is not contractual. These are single observations including mutation acknowledgment, not a performance comparison. This checks client-visible cancellation isolation, not internal subscriber counts, leak freedom or an RPC surviving owner replacement.

## Integrated verification

[Actions 52342008897](https://github.com/auenkr/temporal-rs/actions/runs/52342008897) passed at 1c230a06e. Both mixed-owner jobs (161887490089 and 161887490573) observed all three calls pending, only waiter 0 canceled, and both survivors pending a second later. One replay woke both with equal responses at count 8 and transition 2:7. The record moved from 7 to 8 with unchanged payload and child rows. The existing cancel_backoff selector runs this comparison.
