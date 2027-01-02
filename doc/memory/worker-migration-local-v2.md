# Classic V2 local migration generation and verification

## Integration order

The cumulative range begins at `58960e410cbeb1bcd4de0f4abb5f7cc8ba81d386`.
Include the full `t3/worker-migration-provider` range through
`a0e6fa686500697d7b3d59df2b1836b3924c0877` before applying the local V2
changes, or take the cumulative branch once. The base supplies the scoped
read-group extension, generation service dependencies, registration checks,
32 remote comparison rows and Actions workflow. [Run 53310276301](https://github.com/auenkr/temporal-rs/actions/runs/53310276301)
passed at `a1ce7592fb46d544d544511e7ab641cf62cf942f`. Its follow-up restored
manual dispatch and recorded evidence. See [generation](worker-migration-generation.md).

## Provider boundaries

`Global::with_migration_local_v2` is an alternative constructor to
`with_migration_generation` on a scoped migration read group. Both keep
classic and sharded remote generation. Only the V2 constructor accepts
classic `force-replication-v2` local generation and verification on the
default queue. It requires a caller-supplied replica Admin service bound
to the selected `evals-*` cluster. The activity cannot resolve a supplied
endpoint. The registered global namespace, UUID, name and replica membership
are checked afresh for each attempt. The constructor registers no workflow,
dedicated verification handler, sharded local operation or server selector.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` schedules verification
from the V2 generation callback. `service/worker/migration/fx.go` considers
a successful target DescribeMutableState sufficient. Both describe requests
set `skip_force_reload` and disable `xdc-redirection`. A target miss calls
source History. A missing, zombie or expired source counts as skipped and
contributes to `VerifiedWorkflowCount`. A live source or busy target waits
and retries at the same index. A target NamespaceNotFound ends the activity
without retry. An unavailable target is retryable. The 30-minute no-progress
budget resets after progress. The Rust timeout text omits Go's variable
elapsed minutes and timestamp.

Remote generation resumes at the last completed heartbeat index plus one.
Local activities have no durable activity heartbeat. Retrying either local
step starts its page from zero and may repeat prior work. A successful
local generation marker allows a verification retry without regenerating
the page. The comparison uses synthetic one-page workflows on both runtimes
with shortened retry intervals and two attempts. In-process service doubles
record the calls. The Go process finishes before Rust runs. The synthetic
workflow is only registered in the test and never polls Matching.

Still open are full workflow admission and dependencies, local metadata and
list/count composition, unrestricted targets, custom verifiers, remote
verification recovery, live routed clients, actual cross-cluster delivery,
and standalone archetypes in Rust History. No remote replication handler,
startup path or selector changes are required for these isolated probes.
