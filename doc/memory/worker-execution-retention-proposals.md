# Read-only execution retention proposals

Pinned Go `service/worker/scanner/executions/task.go` resolves the namespace by ID
again in `handleFailures` only for a retention failure. The original Rust dry
run reported `would_delete` from the tag alone. On `wip/dec30-execution-scan-outcomes`
the report now derives that flag from an optional typed request. Rust checks the
registered namespace ID and name against the scoped inventory and preserves the
exact workflow, run and `workflow.workflow` archetype. There is no Admin client
or send path in this activity. Renamed or inactive namespaces are intentionally
outside its scope. The registry can serve the second lookup from cache.

Both NotFound variants suppress the proposal while retaining the validation
finding. Other lookup errors increment skips and allow later rows to run before
the activity returns a retryable error. Go defers the shard task. Rust retries
the bounded manifest at activity granularity, so reports may repeat. A read
failure while fetching a row still stops the scan. SQL enumeration remains
unsupported, and the explicit scanner, dry-run, namespace, database and key
guards in [the fixture description](system-worker-executions-dry-run.md) are unchanged.

## Paired evidence

[Actions 52659802369](https://github.com/auenkr/temporal-rs/actions/runs/52659802369/job/162964986247)
passed at `aeb31ec1c` against Go `6f1263af4e13f70502187053004d4680d582e043`.
[Artifact 18204153471](https://github.com/auenkr/temporal-rs/actions/runs/52659802369/artifacts/18204153471)
contains the reports and runner-formatted Rust sources. Both scan modes matched
all 12 rows in order. Only `execution-read-expired` with run
`22222222-2222-4222-8222-000000000003` yielded a proposal. Both sides checked
the exact identity, namespace and archetype. Pre-cancellation emitted nothing.
The disposable PostgreSQL databases used read-only transactions after seeding.
Snapshots of 12 execution rows and four history nodes matched byte for byte.

The Go handler with a mock registry and the Rust proposal helper separately
checked NotFound, NamespaceNotFound and Internal. Go made zero Admin calls on
all three error paths. Only Internal propagated. The SQL comparison exercised
successful resolution through the real Rust registry. It did not inject a
mid-scan registry outage, measure cache invalidation, run a retrying poller
or execute deletion. The temporary branch trigger was removed after the run.

## Registry failure and recovery

[Actions 52663475782](https://github.com/auenkr/temporal-rs/actions/runs/52663475782/job/162977273651)
passed at `5e443f48d` on `wip/dec30-execution-registry`.
[Artifact 18204393248](https://github.com/auenkr/temporal-rs/actions/runs/52663475782/artifacts/18204393248)
retains the reports and formatted sources. After Rust reported the first row,
an empty list response evicted the cached namespace. The next ID lookup
received NamespaceNotFound or Unavailable at the metadata boundary. Both
passes retained all 12 ordered results including the expired tag and emitted
zero proposals. Only Unavailable returned a retryable ScannerRead after the
last row. Explicit refresh from SQL and a second invocation restored exactly
one proposal for the same expired run in each case. All 17 snapshotted rows
(12 executions, four history nodes and the namespace) remained identical.

Go used the real cold registry with mock persistence for the handler after
validation in both modes. Its getNamespaceByIDPersistence maps even Unavailable
to NamespaceNotFound. Both failures therefore completed without Admin or a
retry error. RefreshNamespaceById restored one exact mocked request. Rust
keeps transient errors observable. The test injects metadata responses,
leaves PostgreSQL running and invokes the activity directly. It does not
measure automatic retry scheduling or cache expiry. No production changes.
