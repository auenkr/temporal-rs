# What a cancellation ID can recover

[Focused exchange 52838250648](https://github.com/auenkr/temporal-rs/actions/runs/52838250648/job/163564966084)
passed on `29c49f857` above `6f24981fa` with Go `6f1263af4`. The final
`worker-cancel-evidence.yml` is manual. Only the staging push trigger was
removed. The Go overlay runs the History mutable-state suite twice, with
Rust between the two passes. Each side writes its own execution info and
HistoryEvent protobufs and reads the other producer's bytes.

Use the [Worker replay](worker-batch-closing-checkpoint.md) ID for
`job:cancel:w2:r2` (`db5d38bb-8c98-5640-bb3d-b1819326096a`) and a distinct
`other-caller` ID on independent fresh states. Keep reason and identity
identical and links empty, as a competing caller could do.

- Go and Rust both distinguish the two IDs in active WorkflowExecutionInfo.
  Both readers recover the peer's exact ID and cancellation flag.
- The cancellation attributes compare equal across callers and languages.
  Event timestamps and other envelope metadata are not caller identifiers.
  Go applies the Rust event to fresh state. Rust checks the decoded Go
  attributes and calls its argument-free cancellation apply method, as
  its history rebuilder does. Both restore the flag with an empty ID.
- This is an in-memory wire and apply test. It does not establish SQL
  retention, live failover behavior, or access to private execution info
  through a public Worker API.

## Consequences for checkpoint recovery

Given a known workflow/run pair and a retained active record, comparing
its stored ID with the deterministic batch ID can establish an ID match
for diagnostics. It cannot discover a missing pair, prove a unique caller
if the ID was reused, or distinguish a successful no-op from a lost call.
Go `service/history/api/requestcancelworkflow/api.go` and Rust
`engine/signal.rs` both skip another cancellation when already requested.
Retry success alone therefore cannot attribute the original request.

The [live query gap](worker-batch-count-parity.md) drops a closed run from
retry membership. The saved checkpoint lacks its identity. An event-only
rebuild can also lose the ID even if the pair is known. Counting by reason,
identity, or estimate would credit unrelated closures. Keep the eleven-run
strict gate open. A shared repair needs durable selection before effects,
replay-safe accounting across both Workers and, for causal attribution,
a winning ID retained across rebuild. Validate with unrelated cancellation
and same-ID retry controls in all four live handovers. No runtime changes.
