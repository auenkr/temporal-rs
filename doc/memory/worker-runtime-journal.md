# Opt-in Rust batch cancellation journal

The Rust Worker batch activity now contains the PostgreSQL backend in
`rust/crates/temporal-worker/src/batcher/activity/recovery.rs`.
The normal `worker-batch` build excludes it. Build the server with
`--features worker-batch,temporal-worker/batch-journal` to include it.
The `planned_handoff` example requires `--features batch-journal`. With
`TEMPORAL_WORKER_BATCH_JOURNAL_URL` absent the activity uses the original
visibility, dispatch and closed-target behavior. No journal connection or
schema is required. There is no automatic migration or default database.

For a dedicated test namespace, provision the accompanying `recovery.sql`
once in a PostgreSQL database. Set `TEMPORAL_WORKER_BATCH_NAMESPACE` for
the existing dedicated Worker registration and supply the journal URL via
`TEMPORAL_WORKER_BATCH_JOURNAL_URL` to every Worker serving those attempts.
The journal needs select, insert and update access to its own tables, plus
schema usage. It stores workflow IDs, queries, run IDs, cursors and request
IDs. Protect these records and the connection URL. No journal code queries
Temporal service tables. The runtime uses the existing routed History client
and requires access to DescribeMutableState, including the database result.

Only non-admin workflow cancellations selected by a visibility query use
the backend. Explicit targets, other operation types and admin batches keep
the stock paths. A configured invalid or unavailable journal fails closed.
Initial lookup and permanent save errors fail closed. A transient insert error
uses the [page save checkpoint](worker-page-save-recovery.md).
See [transient recovery](worker-transient-journal.md) for retries after target
journal outages and during resumed page lookup. Unproven ownership still
counts as a failed target. The journal has no silent fallback
to the stock closed-target success rule.

* Each activity owns a bounded connection pool. A committed page binds the
  workflow run of the batch, namespace ID, job ID, adjusted selector, page
  number, incoming cursor, selected execution pairs and outgoing cursor.
  Matching pages replay before visibility is consulted. An absent resumed
  page requires the exact failed-save checkpoint or the Worker fails closed.
* A cancellation intent commits before dispatch. The Worker checks the
  namespace, workflow, run, cancellation flag and first request ID before
  and after dispatch. An accepted request with the wrong winner gets no
  credit. A matching winner without a previous intent is insufficient.
  Confirmation updates exactly one matching intent. Reconciliation also
  checks History after an RPC error in case a write committed before reply.
* Existing heartbeat events and progress accounting remain unchanged. The
  journal restores membership so that the normal page counters can advance.

## Focused Actions verification

[Runtime cases at ad3e7c2cb](https://github.com/auenkr/temporal-rs/actions/runs/53060555520)
used SDK 1.51.0, pinned Go 6f1263af4e13f70502187053004d4680d582e043
Frontend, History and Matching, and the checked-in Rust Worker. The workflow
checks the Rust tree before building. The pinned Go producer supplies the
SDK application and process launcher. The launcher creates a private
namespace per disposable cluster and reaps the first Worker before starting
the second. No Rust overlay, hardcoded History endpoint, classifier test,
artificial pending future or process barrier is in the runtime backend.

The eval-only `runtime_gate.sql` pauses the fourth intent insert before it
commits. A nontransactional sequence lets the launcher observe the pause.
The source dies after a 2/11 checkpoint and three visible cancellations.
The uncommitted fourth insert rolls back. Attempts resume on Temporal's
activity retry with the original page token. The `race` and `missing`
fixtures intervene during the outage before polling resumes.

| Scenario | Public result | Independent evidence |
| --- | --- | --- |
| Clean | 11 successes, zero errors | Replayed page two, credited the prior third winner and dispatched eight new targets |
| Competing client | 10 successes, one error | Both competing calls returned OK, third belonged to the batch and fourth to the client |
| Missing third intent | 10 successes, one error | The matching History ID was denied credit without its intent |
| Journal database rejects connections | Failed batch activity | BatchJournalError, all 13 targets and controls still waiting, zero cancel events |

Each restart verified 11 distinct target effects, two exclusions and 14
execution, current, history and visibility records apiece. The disabled
batcher suite passed 19 tests. One ignored test requires a separate ledger
coordinator. The offline case disables connections to the journal database
while leaving the Temporal databases available.

[Disabled case at c8b34b1d4](https://github.com/auenkr/temporal-rs/actions/runs/53061320730)
passed without a journal URL or schema. One scheduled Worker attempt
completed 11/11 with both controls excluded. This run also checked the
runner-formatted activity sources. The manual workflow retains all five cases.

## Scope and limitations

Stock Go and disabled Rust do not populate or consume this journal. A
stock source lacks first-dispatch evidence for an enabled successor. A
stock successor ignores existing evidence. Keep the [strict stock failure](worker-batch-count-parity.md)
for mixed handoffs. Do not change settings or databases mid-run. This is
an interrupted-page mechanism, with no global snapshot of future pages,
concurrent Worker fencing, automatic retention, or garbage collection.
Keep records through the full retry and replay window. Go's deterministic
request ID omits the batch run, so job ID reuse against the same target run
requires particular care.

See [planned handoff](worker-planned-handoff.md) for the supervisor protocol.
The deployment operator must fence admission and competing pollers through
replacement. The example checks an attestation and cannot enforce that fence.
Stock Go cannot drain to a requested page boundary. Arbitrary crashes across
implementations can still lose progress or leave ownership unprovable.

## Integration verification on main base 8be8b927b

[Focused Actions run 53073460978](https://github.com/auenkr/temporal-rs/actions/runs/53073460978)
passed all 12 jobs at `55732d1e5add342bf4fc459b15145dc1268f9cc4` with the
pinned Go revision above. The temporary branch trigger was removed after
verification. All three retained workflows require manual dispatch.

* Worker formatting and locked all-target Clippy with `-D warnings` passed.
  The batcher library filter passed 19 tests with one ignored.
* Disabled and clean recovery each reported 11/11 with two exclusions.
  At two saved and three visible, both the foreign winner and missing intent
  produced ten successes and one failure. An offline journal prevented dispatch.
* Both starting implementations reached 11/11 after checkpoints four and
  eight. With PostgreSQL visibility writes blocked, both new-ID cases were
  refused for missing external admission fencing. Both same-ID replacements
  were refused because the original run had closed. All four refusals kept
  four cancellations, zero replacement Workers and two exclusions.

The [strict mixed crash controls](worker-mixed-journal.md) were excluded
from this run. Their known count mismatch remains a compatibility limit.
