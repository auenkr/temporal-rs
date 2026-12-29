# Cancellation handoff with two saved and two visible

[Paired check 162441297445](https://github.com/auenkr/temporal-rs/actions/runs/52506497103/job/162441297445)
passed with two producers. Only Rust → Go ran fresh in this job.

* Go → Rust came from [artifact 18136798689](https://github.com/auenkr/temporal-rs/actions/runs/52504373962/artifacts/18136798689)
  at `39bd9b6773df35cde726bae01c3fc9201a911b0e`. The original
  [job 162434116165](https://github.com/auenkr/temporal-rs/actions/runs/52504373962/job/162434116165)
  remains failed. Its Rust-origin Worker hit a namespace rate limit fetching
  a page before the planned crash. Attempt two was ineligible for the
  attempt-one barrier. That incomplete arm supplies no handoff evidence.
* Rust → Go came from [artifact 18138072871](https://github.com/auenkr/temporal-rs/actions/runs/52506497103/artifacts/18138072871)
  at `eabd29336a0bb3be721e432dae4ece581e9492b9`. The SDK spaced its
  preflight reads by 500 ms and waited two seconds before submission.
  Service quotas stayed unchanged. The job checked the prior artifact's
  run, SHA, name, expiration, digest and matching hostname before combining
  only its gggg directory and SQL result with fresh gggr in temporary storage.
  Both artifacts have seven-day retention.

## Control and outcome

The manual `aligned` option adds an evaluation-only Go Frontend build
overlay for the isolated namespace and batch-canceler identity. It holds
calls beyond two before History until their contexts end. Held calls
cannot fall through to History. Only new calls after the stopped marker
can proceed. No Worker, History or production activation changes.
The page cap of two, one operation per second, query and exclusions
match the [earlier handoff](worker-batch-cancel-handoff.md).

In both directions attempt one saved page one with two successes.
Two cancellations were visible before SIGKILL and again after reaping.
Before replacement the SDK read all 13 histories. Only target-10 and
target-11 had cancellation requests, one each. Their workflow/run pairs
matched the first page. One held call aborted per arm. The new Worker
resumed attempt two at the saved cursor and fetched 2+2+2+2+1 rows.
The forwarding ledger covered exactly two original and nine subsequent
target pairs. Both jobs reported 11 successes and zero errors. Each
target history had one request and ended canceled. Two exclusions
completed untouched. SQL verified 14 executions, current rows, histories
and visibility rows per arm, with 11 canceled and three completed.

The earlier 2/3 runs still fail at 10 reported versus 11 canceled,
including Go → Go. The aligned result isolates a successful timing
window. It does not repair or supersede the undercount.

Pick `886835aa9` and `1def3726` on `8da9f71c`. Skip the temporary
push triggers and removals. The restored manual workflow runs both
directions with paced preflight. That exact fresh pair was not run.
