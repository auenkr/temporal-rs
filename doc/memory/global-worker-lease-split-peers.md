# Global Worker leases with mixed Frontend and Matching

[Actions 52452097461](https://github.com/auenkr/temporal-rs/actions/runs/52452097461)
passed eight new cases at `8d87fafcf240dcfa87305395c551087cf1c91dc2` on
`c6a91a145`, with Go pinned to `6f1263af4e13f70502187053004d4680d582e043`.
Each cell below is the artifact ID for one disposable cluster.

| Worker | History | Go Frontend, Rust Matching | Rust Frontend, Go Matching |
|---|---|---|---|
| Go | Go | 18116552031 | 18115752614 |
| Go | Rust | 18117375212 | 18116067751 |
| Rust | Go | 18116621667 | 18117000929 |
| Rust | Rust | 18115587864 | 18116686758 |

The existing [Go peer run](combined-worker-lease-dec29.md) and
[Rust peer run](global-worker-lease-rust-peers.md) each supply four cases.
Together the three runs cover all 16 startup combinations with unchanged
production code. Only the eight mixed pairs ran here. Select `peers=split`
on manual dispatch to reproduce them. Pair names put Frontend first.

The fixture verifies service executable paths and arguments, matching poller
identities, ListWorkers and DescribeWorker agreement, and three distinct
stable instance keys sharing one group. A second automatic beat advances
the 90-second deadline by 55–65 seconds within the same run. Each final
ShuttingDown snapshot must fall inside the stop interval and preserve
identity, PID, group, instance, queue and start time. Shutdown left the
deadline unchanged. Every log confirms expiry in place with three queues.
The SQL check requires an inactive root without logical timers within
30 seconds of the deadline. Peer PIDs remained stable.

Go Worker uses temporal-system and Rust uses a dedicated evals-global
namespace. This covers graceful stop in isolated clusters. Live swaps,
crashes and concurrent hosts require separate evidence.
