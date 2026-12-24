# Clients of the services (`temporal-client`)

Port of `go/client`: the history, matching, frontend, admin and operator clients, the factory and the bean.

## Use

- `ClientFactory` needs a `temporal_rpc::factory::Factory`, a started `Monitor`, metrics, the dynamic
  configuration and the number of shards. `ClientBean` holds one client per service and one per remote
  cluster. A process should have only one history and one matching client.
- Hold `Arc<dyn HistoryClient>`, `Arc<dyn MatchingClient>` or `Arc<dyn AdminClient>`. They are the server
  traits of `temporal-proto` plus `ReplicationStreams`, `Routing` (matching) and `Close`. The frontend and
  operator clients are `Arc<dyn WorkflowService>` and `Arc<dyn OperatorService>`.
- The factory's clients are `Metered`. Wrap them in `Retryable` with a policy and a condition, as Go does at
  each place of use. All attempts share the time limit of the caller; default limits apply to each attempt.
- Time limits: the smaller one of the request's `grpc-timeout` and the default in `Timeouts`. Set the first
  with `Request::set_timeout`; it is the replacement of Go's context deadline.
- Headers: the metadata of the request goes to the host unchanged, plus the headers of the request that is
  being served (`temporal_common::headers::scope`).
- Errors are the `Status` that the service sent, with its details. `ServiceError::from(status)` gives the type.
- Dropping the future of a request cancels it.

`build.rs` generates the implementations of the service traits from the descriptors: the routing of history
from the `routing` option of the messages, that of matching from tables in `build.rs`. The build fails for a
method it cannot route, so an update of the protos cannot leave one out.

## Routing

- History: the shard's owner comes from the ring with the shard number in decimal as the key. On
  `ShardOwnershipLost` with another owner the request goes there at once. With
  `history.clientOwnershipCachingEnabled` the owner is cached (`history/redirector.rs`).
- Matching: a request for the root partition of a queue goes to any partition, unless another partition has
  forwarded it. Tasks go to a random partition or, if the server reports backlogs, to a short one; polls go
  to the partition with the fewest polls of this client. The server tells the number of partitions in the
  header and trailer `PartitionCounts` (`matching/counts.rs`), which the matching service has to use as well.
- `Routing::route` gives the matching host of a partition, `next_route_change` when that may change.
- Connections to hosts that left are closed after the configured delay, not at once, because the host still
  finishes requests.

## Facts about Go worth knowing

- `ListTaskQueuePartitions` reports as the owner of a partition the host for its RPC name. The clients route
  by another key, so the answer is not where requests go.
- A Go server sends the headers of a stream only together with its first message. `ReplicationStreams::open`
  therefore returns when the request is on its way and does not wait for headers.

## Differences from Go

- Go's test hooks that force a partition do not exist here. Tests name a partition (`/_sys/queue/3`).
- `Connection` reconnects at once when asked (`reset_connect_backoff`), as Go's `ResetConnectBackoff`.

## Tests

- Unit tests run against servers in the same process (`src/testing.rs`).
- `tests/interop.rs` is ignored in a plain `cargo test`. `client-interop.yml` runs it: two history and two
  matching hosts written in Go, and a Rust process that joins their ring and has to find the owners by
  itself. It covers all 64 shards, 120 partitions, workflow tasks, replication streams, and a history host
  that shuts down, comes back and crashes.

In Actions run 51484919954 the crash phase finished with 88 completed calls
and no errors. In-flight retries can stall the eight traffic generators until
ownership converges. Allow up to 120 seconds to complete the >500 request
sample before stopping them. The separate five-second post-recovery check
still requires zero failures.

Run 51499427629 lost history-1 before it joined the ring. Its server log
showed SaveClusterMetadata expected version 2 but found 3 twice during
ApplyClusterMetadataConfigProvider. Each Go process updates metadata.
Start each after the preceding RPC listener binds, including after the
first matching server. A single initial sleep does not serialize startup.

In run 51503291847 graceful shutdown closed the connection while Hyper
was dispatching three RPCs. Tonic mapped the transport's Canceled error
to Cancelled and the retry policy correctly declined ordinary cancellations.
Map Hyper dispatch cancellation and channel closure to Unavailable in
temporal-rpc. A gRPC cancellation with no such source remains Cancelled.

Run 51505577905 exposed a nondeterministic wrapper fixture. Matching allows
two attempts. Injecting a failure on each of two servers lets a randomly
rerouted retry hit another failure. Use a single host and verify exactly
four attempts for three successful logical requests.

## Shared production startup for matching and frontend

The client-only integration branch is `worker/m1-client-shutdown` based on
`worker/client` (8422892). It includes the Bean and excludes CHASM. The
transport-only change is 96738fa plus 8135c89 for runner formatting.

Start cluster metadata, the namespace registry and membership before
building the shared client set. Use the configured shard count and the
process RPC factory. The following assumes `registry` is an Arc to the
started namespace registry and `clusters` is an Arc to cluster Metadata.

```rust
use std::sync::Arc;
use temporal_client::{Bean, ClientBean, ClientFactory, NamespaceNames};
use temporal_common::error::ServiceError;
use temporal_namespace::Lookup;

let factory = Arc::new(ClientFactory { rpc, monitor, metrics, config, shards });
let bean: Arc<dyn Bean> = Arc::new(ClientBean::new(factory, clusters)?);
let names: NamespaceNames = Arc::new(move |id| {
    registry.cached(Lookup::Id(id))
        .map(|ns| ns.name().to_owned())
        .ok_or_else(|| ServiceError::namespace_not_found(id))
});
let matching = bean.matching(names)?;
let history = bean.history();
```

A cache miss here reports namespace not found. Refresh asynchronously
outside this synchronous callback if the service requires read-through.
The first successful matching call installs the resolver for the lifetime
of the Bean. Share Arc clones with handlers and background workers.
Use bean.frontend() for local workflow RPCs and bean.admin(cluster)? for
administration. Drain callers before the process owner calls bean.close()
once. It unregisters the metadata callback and closes history and matching.
Stop membership afterwards. The RPC factory owns the other connections.
