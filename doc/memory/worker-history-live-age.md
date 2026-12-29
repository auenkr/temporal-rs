# History scanner minimum age during an active scan

Pinned Go 6f1263af4 passes HistoryScannerDataMinAge through the Worker
configuration as a function. In service/worker/scanner/history/scavenger.go
filterTask reads it for each branch. Rust used to freeze that value while
building Global::queues. Raising the minimum age could leave a running Worker
deleting orphan branches under the earlier, less restrictive policy.

The shared History activity now reads the dynamic property after the
rate-limit wait for each row. Persistence QPS still snapshots once per
activity. The fixed-age registration API remains constant. Negative age
values retain Rust's existing zero floor. This change does not alter the
namespace, SQL target, verification or queue registration guards.

[Run 52591000115](https://github.com/auenkr/temporal-rs/actions/runs/52591000115/job/162732180841)
passed at df033b122 on integrated base a05fbb623. Artifact 18175555892
contains the pinned Go eligibility list and retention fixtures. The manual
worker-history-retention workflow checks the registered Rust activity
against the Go list.

The test sets the initial minimum to one hour after registration. Describing
the first two-hour-old branch raises the threshold to four hours. The
next two-hour-old branch is skipped before DescribeMutableState. A
five-hour-old branch lowers the threshold back to one hour. The final
two-hour-old orphan then qualifies. The comparison observed three successful
inspections, one skip, zero errors and one recorded delete for the orphan.
The protected branch would also return NotFound if incorrectly inspected.

The eight existing retention cases, boundary test, Rust recording-client
comparison, 36 Worker tests and targeted formatting passed. Three live
migration tests were ignored. The age comparison used in-memory settings and
mock inventory with the real Worker registration path. It did not test file
reload latency or issue SQL deletes. Stock Worker activation remains disabled.
Automatic retention verification still needs separate namespace registry
and Admin composition after a successful describe. Keep lookup failures
distinct from missing-state errors that authorize orphan deletion.
