# Direct History SignalWithStart replay

The Frontend start/lost-response and Nexus fixtures invoke other services.
The shard tests exercise the engine but not a replacement owner. This pair
calls History directly at 127.0.0.1:7234, with pinned Go peers and default
request ID deduplication. It branches from c423b83f, not the opt-in CHASM
backlink branch.

Pinned Go `signalwithstartworkflow.dedupSignalWithStartRequest` checks the
current run's signal set before reuse policy, including after termination.
The creator gets Started=true on retry; a distinct signal gets false.
Both must keep their links, run ID and first execution ID. An unpolled queue
keeps the expected history at start 1, signal 2, schedule 3, signal 4, then
termination 5. Read the two IDs from SQL and force mutable-state reloads;
check a single execution/current pointer and unchanged bytes and version
across replays and ownership changes. Go takes over the open run; the
original implementation takes back the closed run. Baseline replaces Go
with Go. This does not exercise continue-as-new or concurrent requests.

Actions workflow `History remove signal mutable state`, branch-specific
artifact `history-signal-with-start`. Coordinator confirmed 52064469634 passed at 76a392e8.
