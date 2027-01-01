# Planned cancellation handoff at the first completed page

The opt-in `temporal-worker` example `planned_handoff` is a supervisor
check for a dedicated, fenced cancellation job. The server never invokes it.
`worker-planned-handoff.yml` runs it between the source process reap and
replacement startup. The existing manual [crash controls](worker-mixed-journal.md)
and all server defaults remain unchanged.

## Trust and scope

The operator must control all pollers, exclude other dispatchers, prevent
new runs or membership changes, and resolve any in-flight RPCs before
approval. Use a private journal database and trusted local observations.
A PID in JSON does not enforce a fence. The launcher starts a single system
Worker in an isolated cluster and reaps it before opening the check. The SDK
captures one fixed `WorkflowId IN` selection, two excluded controls, the
first and post-stop pending activity, public running counts, individual
histories, an unfiltered-by-status membership scan and an open scan starting
at the real saved cursor. The adapter supplies those observations on stdin.
The operator needs access to the routed History endpoint (`HISTORY_ADDRESS`)
and journal database (`TEMPORAL_WORKER_BATCH_JOURNAL_URL`). This example
assumes a trusted isolated network and one History instance.

At 0.55 requested operations per second with one processor and a two-row
cap, a 2.5 second heartbeat can land between operations two and three.
Stock Go cannot be instructed to pause at a page, consume Rust intents,
or acknowledge a drain. Rate limiting creates an opportunity to stop.
The supervisor rejects a missed window. SIGKILL and reap prevent further
submissions by that process but cannot revoke an RPC already sent to another
service. This experiment cannot guarantee safety after arbitrary crashes,
with competing pollers, changing queries or delayed external writers.

The check accepts only attempt one at page one. It compares the durable
History heartbeat and owner against both observations, validates the exact
partition of selected runs and checks persisted deterministic cancellation
request IDs for the completed set and absence of requests for the rest.
Rust sources also require the journal page boundary and confirmed intents.
For a Go source, an empty journal is required. The operator transaction
stores only the actual next SDK page and its tokens for Rust attempt two.
No intent or count is synthesized. The Worker still rejects missing first
pages under its normal journal rules. On timeout or uncertain commit keep
pollers stopped and reconcile the journal before any further action.

## Focused Actions evidence

[Run 53065297608 at ce5807366](https://github.com/auenkr/temporal-rs/actions/runs/53065297608)
used stock Go 6f1263af4e13f70502187053004d4680d582e043 and the real Rust
server with `worker-batch`. Both directions passed. Public running counts
were 2/11 with zero failures and the stopped ledger contained those two
runs. Attempt two completed the other nine. Public completion was 11/11
with zero failures. Each selected history had one cancellation. Both
controls stayed open until SDK cleanup. Each SQL check verified 14
executions, current rows, histories and visibility rows, 11 canceled and
three completed. Go to Rust consumed the sealed page with nine confirmed
Rust intents. Rust to Go retained just the two confirmed source intents.

Before authorization, both jobs rejected duplicate membership, a missing
reap and conflicting progress. The Go-source test also supplied a false
cursor consistently across observations and saw durable History reject it.
The Rust-source test temporarily cleared confirmation in the isolated
journal and verified refusal before restoring the two confirmed records.
The launcher bounds the guard subprocess at eight seconds. A separate
post-run lock contention test in each job forced the four-second Rust
timeout against a seven-second SQL lock, with a six-second shell watchdog.
[The initial run](https://github.com/auenkr/temporal-rs/actions/runs/53064420614)
passed the scheduled SDK checks but contacted the stopped History service
before the timeout probe reached the database. The check now acquires the
journal lock first. The table locks cover the journal schema's three tables
and can delay unrelated writers. Use a dedicated database for this check.
