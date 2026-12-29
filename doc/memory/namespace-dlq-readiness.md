# Read-only PostgreSQL namespace DLQ readiness

[Worker ingress evidence](frontend-dlq-ingress.md) shows how newly
delivered tasks can fall below a retained acknowledgment. The existing
[single SELECT](../../evals/scripts/namespace-dlq-visibility.sql) counts
excluded rows. Rust also has a [paged hidden-message reader](../../rust/crates/temporal-persistence/src/manager/replication_queue.rs#L172-L185).
Neither establishes when those rows appeared. Keep the existing Rust
merge safeguard. The [diagnostic](../../evals/scripts/namespace-dlq-readiness.py)
adds an optional comparison with an earlier empty snapshot. It does not
read message bodies, modify queues or start a service.

## Operator interpretation

Use Python 3 and psql with libpq settings for the intended primary
persistence database and trusted schema search path. The observer needs
schema usage and SELECT on queue(queue_type, message_id) and
queue_metadata. Use a read-only role with complete row visibility. Do
not point it at visibility storage, a filtered view or a replica.
The script uses one read-only transaction per invocation with a
10-second statement timeout. It targets legacy queue type -1 and the
pinned Json encoding. It does not inspect History Queue V2.

From the repository root in an authorized diagnostic environment, capture
a sample. Keep it only if the queue is already empty. Never empty a queue
to create a baseline.

```sh
python3 evals/scripts/namespace-dlq-readiness.py > before.json
```

After an independently observed publication, compare against that trusted
file. A single invocation without a baseline also works for triage.

```sh
python3 evals/scripts/namespace-dlq-readiness.py --after-empty before.json
```

| Exit | Meaning |
| --- | --- |
| 0 | No committed rows at or below the acknowledgment in this sample. An empty queue with retained acknowledgment remains at risk. |
| 1 | At least one row is excluded by the normal read bound. Inspect hidden count, first and last hidden IDs and count above the bound. |
| 2 | Inconclusive. Check connectivity, metadata, encoding and baseline identity before relying on the result. |

A single snapshot reports hidden rows without claiming a refill.
With an earlier empty sample, the script checks database, server address
and port, postmaster start time, relation OIDs, sample ordering, metadata
version and acknowledgment. A restart or changed identity requires a new
baseline. The identity check is a guard against accidental mixing. It
does not authenticate snapshots or detect every restore. Protect these
files because they include database and host identifiers.

A hidden_after_empty result establishes that committed rows appeared
between samples under the same observed bound. It cannot distinguish a
new logical task from a retry, restoration or redelivery, establish prior
application, or prove that the acknowledgment was wrong. A single clean
sample cannot exclude prior loss. Pause destructive administration and
reconcile writer observations, namespace identities and application
records before recovery. Do not infer replay safety from IDs, reuse a
saved purge bound or reset metadata based on this report.

## Verification

[PostgreSQL 17.5 job 162583581070](https://github.com/auenkr/temporal-rs/actions/runs/52548278639/job/162583581070)
passed at `db0af5063e9dd3407f4d4ce9e635f414ab8cbefc`. The [14 controls](../../evals/scripts/tests/namespace-dlq-readiness.py)
used independent disposable schemas, a separate writer and a read-only
observer without message payload access. Full fixture rows were checked
before and after each observation. No reset or deletion was used.

* At acknowledgment 1 the empty queue warned about retained state. IDs 0
  and 1 were hidden. Adding 2 left two hidden and one above the bound.
  Without the earlier sample the same hidden IDs carried no refill claim.
* A partial drain retaining 2 and 3 at acknowledgment 1 stayed clear.
  An unrelated queue row was ignored. An open writer transaction with
  IDs 0 and 1 stayed invisible until commit. Both pending tasks were
  above acknowledgment -1 after commit. These are persistence controls,
  not a claim to detect a Worker's in-memory processing state.
* Nonempty and different-source baselines, missing metadata, malformed
  acknowledgment, wrong encoding and conflicting field spellings were
  inconclusive.

On `556090cd2` take `5eb4a0bf7` and this note only. The final
[workflow](../../.github/workflows/namespace-dlq-readiness.yml) is manual-only.
