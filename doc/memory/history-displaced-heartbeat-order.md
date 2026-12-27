# Reordered heartbeats on a displaced activity

Base `c68ea2c02`, Go `6f1263af4e13f70502187053004d4680d582e043`.
Run `history-displaced-order.yml` to vary only the original active History.
The two real heartbeat payloads have different details and counters. The
relay exchanges their sync attributes and versioned transitions, not task
IDs, watermarks or priority: Go's task tracker filters descending IDs.
This tests artifact order 1,3,2,4, not a network reordering of whole frames.

In `52145030219`, the Go control checkpointed inactive run 3 then 2 and
already had Completed/Terminated at record 3 with the second heartbeat,
not the ordered fixture's Zombie/Running. The termination frame was held.
Rust instead disconnected on `unsupported noncurrent activity update` at
17:37:06 UTC on shard 4 and missed the original stream checkpoint.

The repair only handles an ahead-of-local mutation base on an otherwise
compatible displaced zombie. Release both leases, fetch source state via
the verification repair path, and require coverage of the incoming tip
before returning to the stream. A second gap during repair fails rather
than recursively fetching. No application retries or fabricated acks.

Passing pair `52146729572` at `0314907b4` (Go job `161248002573`, mixed
job `161248003040`). Slots and observed same-stream checkpoint:

| Original History | Promotion | Slots | Ack | Record 3 before terminal release |
|---|---|---|---|---|
| Go | 1 to 2 | 1048608,1048610 | 1048611 | Completed/Terminated |
| Go | 2 to 11 | 1048581,1048583 | 1048584 | Completed/Terminated |
| Rust | 1 to 2 | 1048595,1048597 | 1048598 | Zombie/Running (snapshots) |
| Rust | 2 to 11 | 1048581,1048583 | 1048584 | Completed/Terminated |

Go sent count 3 from base 2 to Rust on failback. Before terminal release,
the receiver had the exact latest heartbeat and conflict outcome. Covered
terminal replay did not change CHASM rows or record version. Both cells
kept the winner's current pointer including xmin and running rows stable;
explicit and implicit reads agreed, the original winning token completed,
and both pairs were checked after failback. No claim about Rust outbound
incremental gaps, missing starts, equal versions or restart durability.
Actions `52148846567` passed gofmt and rustfmt after wrap-only `857d507bc`.
