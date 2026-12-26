# Matching owner loss and pre-crash SQL snapshots

## Original observation

On `e5c581214e3ba76cad0b1e0c343e8f7f06ac3524`, Actions 51962451346
(artifact 17918947682) passed Go/Go, Rust/Rust and Go/Rust. Rust/Go
cycle one failed **before** killing the Go peer. No rerun of that job.

- At 15:09:13.501 UTC, the four local backlog estimates were zero.
  Partition 1 belonged to Go PID 15996 on 7335. Rust PID 15833 on 7235
  owned partitions 0, 2 and 3. History routed 48 scheduled event 2 adds.
- `rust_go/receipts.tsv` and `routes.tsv` join on the History process and
  sequence. All 36 Rust calls returned OK. Go received 12. `15849-1`
  (workflow `ac7db47396ac48bb`, run `628664e587a0104b`) returned OK at
  15:09:13.523. The other Go sequences were 15, 18, 20, 21, 25, 29, 33,
  40, 43, 44 and 45, received between 15:09:13.673 and 15:09:13.873.
- At 15:09:14.012 the estimates were `[15 12 11 10]`. The one-shot SQL
  assertion failed at 15:09:14.049 with `[15 1 11 10]`. Only afterward,
  at 15:09:14.052–.054, those 11 calls completed with gRPC Unavailable
  (converted Unknown). No successful return was missing by count. The
  original SQL log did not identify individual missing rows or include a
  later snapshot. It cannot prove the identity of the single peer row,
  whether the other calls would have committed, or permanent task loss.

## Readiness and invariants

`b6513ab0bf46976be4e529b59786eee5f22f93f8` changes only the fixture.
Go `6f1263af` describes approximate stats per partition. Individual RPCs and
an independent psql transaction do not form one consistent snapshot. In Go
`service/matching/db.go`, CreateTasks and backlog reads both lock the DB
object, so the counter increment alone does not prove early visibility.

Sample both stores after starting the workflows, then require the split
estimate and all 48 exact identities before owner loss. Only absent rows
can wait up to ten seconds. Check each observed row byte-for-byte on every
subsequent snapshot. Fail immediately on a changed, vanished, unexpected,
malformed or duplicate row, SQL error or invalid final split. After loss,
keep the single strict SQL comparison, workflow results and history checks.
The opaque workflow/run keys in the log use the same hash as routes.tsv.

Actions 51966842771 job 160672509414 (artifact 17920425393) passed all four
pairings, two cycles each. All 384 initial workflow rows were present on
the first read and unchanged after takeover. Each pairing had 146 successful
schedules with receipts, including the timeout control, and no duplicate OK.
Rust/Go had four additional Unavailable attempts without receipts.

## Independent descriptor coverage

Actions 51966243839 job 160670533862 on `e5c581214` passed the legacy
unload regression and found Go 44/44, Rust 44/44 and paired 44/44. Inputs
were describe 51962242291, combined Nexus 51962175528, broad 51962181214,
poll restart 51962434516, force 51962436838, polls 51962438991, dispatch
51962441112, stream 51962444214, recovery 51962446571 and replication
51962448988. This checks shared method/window/caller/status observations.
It excludes the failed two-host trace and cannot clear that failure.

## Delayed receipt control

Keep `c0a70b74315c77601efc3c31fa877f64354c71c9` on the separate
`wip/m5-hosts-snapshot-control` branch. Actions 51968842515 job 160678827759
(artifact 17920169420) held Go peer requests after receipt and before the
handler ran. The control enters the SQL barrier before checking approximate
stats to avoid deadlocking on requests deliberately prevented from reaching
the handler. It releases the peer on the first incomplete barrier sample.

Go/Go saw `[13 0 0 0]` twice, Rust/Go `[14 0 0 0]` twice. Joining `held.tsv`
to `routes.tsv` by sequence, then to the SQL logs by opaque workflow and run,
found 35 and 34 held identities respectively. All 69 were pending twice and
stored once. Each had one peer receipt and returned OK. Both cycles in all
four combinations passed the exact 48-row pre/post comparison, delivery and
history checks. Each pairing had 146 successful schedules and no duplicate OK.
This demonstrates an incomplete read during dispatch without loss. The
control does not reproduce the original estimate timing or prove the cause
of that particular estimate. Keep the unmodified original failure for comparison.

## Teardown integration `843ef0dd42ae902086b6cffbad4534e1666f40bd`

All eight focused runs passed. Poll restart 51970647977, force 51970650420,
polls 51970653663, dispatch 51970656271, stream 51970659048, recovery
51970661660, replication 51970664295 and hosts 51970666931. Each host
pairing recorded 146 successful schedules and zero duplicate successes.
Additional Unavailable attempts without receipts numbered 14 Go/Go, 0
Rust/Rust, 6 Go/Rust and 11 Rust/Go.

With describe 51970361425 and combined 51970392019, gate 51973089915
correctly failed at 42/44 on both sides. QueryWorkflow and
RespondQueryTaskCompleted need the broad trace. Broad 51970398443 failed
in restart_matching_with_backlog. Activity deadline mode returned empty
DeadlineExceeded after 9.259 ms with an 8 ms deadline, while OK and cancel
modes also returned the requested codes. The fixture additionally requires
ctx.Err() to be non-nil at the instant of checking. The artifact does not
record that value. No broad retry or override by M5.

## Deadline budget revision `e4a77e11cc2a5c6c4a5e7ab72f94ce727bc61577`

Actions 51976648789 job 160703457914 passed the legacy unload regression
and exact descriptor comparison with 44/44 Go, 44/44 Rust and 44/44 paired.
The successful broad input restored both query names missing above. The
11 same-revision inputs were describe 51973768829, combined 51973807640,
broad 51973788879, poll restart 51973950751, force 51973953144, polls
51973957695, dispatch 51973962051, stream 51973966472, recovery 51973970741,
replication 51973975307 and hosts 51973979562. SDK 51973801845 separately
passed. All four host pairings had 146 successful schedules with receipts
and no duplicate success. Go/Go had 27 additional Unavailable attempts
without receipts and Rust/Rust had 14. Neither mixed pairing retried.
Coverage requires a shared window, caller and status per name and does
not establish identical behavior for every request.
