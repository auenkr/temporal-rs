# Stock Go and journal-enabled Rust handoffs

Base ac8df79ae. The manual `worker-mixed-journal.yml` runs the pinned SDK
producer on private namespaces with unmodified server builds. Frontend,
History and Matching stay on Go 6f1263af4e13f70502187053004d4680d582e043.
Only the system Worker changes after SIGKILL and reap. The launcher supplies
`TEMPORAL_WORKER_BATCH_JOURNAL_URL` to the server environment. Stock Go
ignores it. No Go code reads or populates the journal for recovery.

## What survives a handoff

Go `service/worker/batcher/workflow.go` defines HeartBeatDetails with
PageToken, CurrentPage, TotalEstimate, SuccessCount and ErrorCount. In
`activities.go`, recordCompletedPages moves only over completed contiguous
pages. On activity retry, the Worker uses PageToken as a visibility cursor
and CurrentPage as its page number. Rust Pages::record follows the same
rule. Neither format binds an incomplete page to its workflow/run pairs,
request IDs or outcomes. A heartbeat at two successes is identical whether
the third target was untouched or canceled after the last checkpoint.
Neither the estimate nor disappearance from an open-only query proves who
canceled it. Adding a count without advancing a real cursor could also
count a still-visible execution twice.

[Mixed run at b0b4fbf49](https://github.com/auenkr/temporal-rs/actions/runs/53062336309)
used a query with eleven exact IDs, two controls, a two-row Frontend cap,
one processor and one operation per second. Rust sources used the
[SQL test gate](../../evals/worker/testdata/runtime_gate.sql) before the
fourth intent committed. Go has no journal gate. Its launcher killed on a
public 2/3 sample and verified the actual outage ledger before replacement.

* [Interrupted Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/53062336309/job/164310098117)
  failed the strict 11/11 gate. The Rust source confirmed three winners in
  PostgreSQL, but the cursor only covered two. Go resumed attempt two,
  ignored the records and reported 10 successes out of 10. All eleven
  selected histories each contained one cancellation. Both controls were
  untouched and SQL verified 14 executions, current rows, histories and
  visibility rows, with 11 canceled and three completed. This case remains
  red to preserve the original count requirement.
* [Checkpointed Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/53062336309/job/164310098433)
  passed 11/11. The launcher set the existing Rust-only
  `TEMPORAL_WORKER_BATCH_PAGE_SIZE=1` and waited for three saved and three
  visible. The saved token matched the outgoing third and incoming fourth
  journal cursors. Stock Go consumed that real cursor with its usual page
  size. All effects, exclusions and SQL checks passed. No custom heartbeat
  field or server change was needed. This is a completed-page control. A
  smaller page cannot guarantee a heartbeat between the cancellation and
  an arbitrary crash. External quiescence and a proven checkpoint matter.
* [Interrupted Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/53063106879)
  passed the refusal check at d7088c5f7. The first checker expected a
  terminal Describe artifact that the failure path had not captured.
  The corrected SDK saves it and checks the failed state and zero public
  counts. The source saved two and canceled three. No selection or intent
  records existed. Rust attempt two returned non-retryable BatchJournalError
  for the missing first-dispatch page. Final histories and visibility show
  three canceled and ten open, including both exclusions. The failed job's
  0/0 public response reflects no pending activity and no completion stats.
  It does not erase the three effects or prove a successful recovery.

Keep journal-enabled Rust attempts together for interrupted-page recovery.
No safe runtime conversion of the five existing fields can reconstruct
missing first-dispatch records in either direction. This change implements
the checkpointed control using the existing Rust configuration and preserves
the runtime refusal. It does not grant credit for an inferred target or
change the stock control. See [runtime evidence](worker-runtime-journal.md).
