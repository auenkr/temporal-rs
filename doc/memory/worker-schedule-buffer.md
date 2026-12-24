# Schedule overlap decisions

Go resolves unspecified policies at consumption time in
`service/worker/scheduler/workflow.go`. Keep the original buffered entry intact
when carrying it forward. An updated default may change its next decision.
The initial idle non-overlapping start is provisional. A later cancel or
terminate replaces it. With a running execution both flags can be set, and
either suppresses all concurrent starts. Buffer-one shares the waiting list
with buffer-all and cancellation requests.

The worker compatibility overlay calls Go's own resolver and ProcessBuffer
for all buffers of length zero through four with seven policies, seven
defaults and both running states. The 39,214 rows encode request IDs in order,
both flags and skip counters. Rust also checks manual and preview behavior for
limited actions. Consuming a limited scheduled action increments the internal
conflict token. This port covers deterministic decisions only. Workflow task
handling and CHASM persistence still require integration.
