# One sticky run through rollback

Stacked on `2bfff3a2` (integration notes) and `19fa99d0`. The paired job's
manifest records boot binaries. On the candidate side the harness swaps its
initial Rust History to Go **before** creating the workflow. The run itself is
Go -> Rust -> Go; control is Go -> Go -> Go. SwapHistory checks replacement
executables and the scenario requires unchanged Go peer PIDs. The same Go SDK
worker and its cache stay alive on a unique queue for all three workflow tasks.

The first Go task establishes a sticky queue. The middle host accepts `mutate`
and commits a workflow-task completion plus a SideEffect marker. Capture all
nine events before stopping that host. On both sides of each swap compare
execution bytes and record version, next ID, sticky name/timeout and increased
shard range. Final Go accepts `finish` and returns `once-recorded-done`.

Require exactly three nonempty SDK task deliveries. Compare their history
protobufs to final events 1–3, 4–7 and 8–12, using the prior task's actual
started ID. Check every schedule/start/completion link, both ordered signals,
one linked marker, one linked completion, unchanged nine-event prefix and one
completed SQL run. A fresh Go SDK replayer must accept all 14 events. This
checks one successful round trip, not fault injection or duplicate RPC retries.

Workflow `History sticky round trip`, artifact `history-sticky-roundtrip`.
Inspect both traces for the pre-rollback marker, replay windows and cold replay
result. Only this scenario is selected on the new branch. Runner result pending.
