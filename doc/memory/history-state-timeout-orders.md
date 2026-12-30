# Four-run timeout snapshot orders

Use `timeout_orders=true` on `history-state-backfill.yml`. The eval inserts
the fourth run at each position in the six three-run permutations and
excludes forward and reverse order. Those two ran in
[52791165398](https://github.com/auenkr/temporal-rs/actions/runs/52791165398).
The remaining 22 orders exercise 88 chain runs per receiver with native
delivery blocked. Run 0 continues as new, 1 and 2 time out with retries,
and 3 times out at the attempt limit.

At Go pin 6f1263af4e13f70502187053004d4680d582e043,
`service/history/ndc/transaction_manager_new_workflow.go` compares
the incoming workflow with current via HappensAfter. Persisting an
older closed run does not require loading every intermediate run.
Rust's ancestry walk used to propagate NotFound for run 2 when 3 arrived
before 1 and 1 arrived before 2. For example, order 3, 0, 1, 2 reaches
that lookup while backfilling run 1.

Only the snapshot caller can allow this missing intermediate. The incoming
timeout's successor must equal the exhausted owner's previous run ID.
Both sides must have the same retry limit, the owner must be exactly two
attempts ahead with a newer clock, and its start must carry a timeout
retry. The lookup must return NotFound for that exact run. Existing
intermediates still undergo normal ancestry validation. A later run 2
must validate both links. The HistoryV2 caller keeps its strict walk.

[Run 52793097460](https://github.com/auenkr/temporal-rs/actions/runs/52793097460)
on d62105e03 passed all 22 orders on Go and Rust, formatting and seven
focused Rust tests. Each receiver fetched each chain history once.
No linked run became current. Once present, run 3 remained current
through duplicates, stale run 2 rejection (Aborted) and full replay.
Checks covered SQL execution and tree counts, decoded history nodes,
branch identities, attempts, links and unchanged storage on stale replay.
Together the two runs cover all 24 permutations.
