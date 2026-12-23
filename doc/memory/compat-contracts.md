# Compatibility contracts

Go reference: the commit pinned by the `go/` submodule. Never edit `go/`.
A Rust service is interchangeable only if every relevant contract holds.

1. **Membership**: ringpop over TChannel (`common/membership/ringpop`, `temporalio/ringpop-go`,
   `temporalio/tchannel-go` at the versions in `go/go.mod`). Includes SWIM gossip, labels,
   checksums, and an identical hash ring, so every node agrees on shard and task queue owners.
2. **gRPC**: public API plus the internal services under `go/proto/internal` and `go/chasm`:
   method names, headers, error details (`common/serviceerror`), deadlines, long polls, TLS.
   Also the frontend HTTP and Nexus endpoints.
3. **Persistence**: the same `go/schema` (Cassandra, MySQL, PostgreSQL, SQLite, Elasticsearch),
   the same queries and conditional-write semantics, and mutually readable serialized blobs.
4. **Hashing**: history shard, task queue partition and ring hashes must be bit-identical.
5. **Opaque tokens**: task, page and history tokens can be issued by one implementation and
   consumed by the other.
6. **Configuration**: same YAML, templating, environment variables, dynamic config keys, CLI flags.
7. **System workflows** (`service/worker`): same workflow/activity names, task queues, payloads, and
   deterministic command order, so Rust can replay histories started by Go and vice versa.
8. **Metrics**: same names and tags where dashboards depend on them.
