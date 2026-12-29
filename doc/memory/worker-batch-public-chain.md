# Batch cancellation across five successive cursors

[Run 52483446917](https://github.com/auenkr/temporal-rs/actions/runs/52483446917)
passed [paired job 162363494938](https://github.com/auenkr/temporal-rs/actions/runs/52483446917/job/162363494938)
at `ed51fd6ac6587d9a2d8a5136f438d2d4298aa4bb`.
[temporal-worker-batch-chain](https://github.com/auenkr/temporal-rs/actions/runs/52483446917/artifacts/18129296447)
has seven-day retention. Pick `7ba448cfd` on the capped query fixture
described in [the two-page comparison](worker-batch-public-pages.md).
Skip the temporary trigger and its removal. The restored manual workflow
accepts `chain_query=true`. For retained checker replay set CANARY_BATCH_QUERY,
CANARY_BATCH_CAP and CANARY_BATCH_CHAIN to true and supply the recorded
GO_SERVER and RUST_SERVER paths to evals/scripts/check-batch-cancel.py.

Frontend, History and Matching stayed Go. Each arm had a fresh eval namespace
and databases. Only the system Worker changed from Go (gggg) to Rust (gggr).
SDK preflight matched all 13 running workflow/run pairs over seven pages and
the exact 11 selected pairs over six pages before submitting the batch.
Both excluded workflows remained open until signaled to finish.

The Go Frontend observation overlay recorded each Worker's adjusted query,
requested size 1000, namespace cap 2, rows 2+2+2+2+2+1 and all five distinct
returned cursors resubmitted byte for byte. Both arms had an empty final
cursor and the exact target set. Each passed six existing mutation checks
and nine additional rejections covering each missing continuation, a missing
page, a repeated cursor, duplicate targets and missing overlap evidence.

Both arms recorded **[0, 0, 1, 3, 5, 7]** visible cancellations before
the six fetches. The checker compares public CountWorkflow response receipt
times with Frontend request entry times on the same runner clock. Values
are lower bounds, with zero also used before any sample. Pages three through
six therefore encountered a changing population. The first continuation
has no evidence of a prior completed cancellation. Configured concurrency
one and one operation per second are pacing inputs only. Sampling cannot
establish exact commit times, a shared transaction snapshot or a guarantee
that either implementation waits for every previous page to finish.

Each batch completed with 11 successes and zero errors. Each target history
had one cancellation request with the expected identity and reason.
Stopped-service SQL verified 14 executions, current rows, histories and
visibility rows per arm, with 11 canceled and three completed including
the batch itself. This covers the isolated capped query only.
