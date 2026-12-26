# Matching Cassandra driver override

Source: crates.io `scylla` 1.10.0, crate SHA-256
`3f26fa42ed36f44d8d252f309d7d225dae850dcf10dfe6f8aabb92b62353ee53`,
upstream `scylladb/scylla-rust-driver` revision
`c241e54c3b0a0316e5a9828fecafd4e293e7ea5a`. The archive's VCS metadata,
manifests, tests and README are preserved. LICENSE-MIT and LICENSE-APACHE
come from that revision. See import commit `ca6b26492153b9298cf89a5b7a520c67ff9f0502`.
The separate upstream development lock is omitted; the driver test job
extracts it from the verified archive. Production builds use `rust/Cargo.lock`.

This copy is not for publication. Only `temporal-matching-cassandra` uses
the exact path dependency. This is not a workspace-wide registry patch.
The local changes add opt-in `SessionBuilder::socket_budgets`, forward the
limits through session and connection config, and extend the request channel
with flush notification. `network/connection/bounded.rs` limits writes;
`stream_slots.rs` handles cancellation before sending. The response timeout
is distinct from a broken connection and must not trigger retries. Existing
sessions without budgets keep the original writer and request timeout policy.

For updates, verify the new registry archive and both license files, compare
against the unmodified import, port the local delta and update the exact
dependency, lock and standalone driver test checksum together. Monitor
upstream changes and advisories explicitly: a registry update will not bump
this path dependency. Run `cassandra-transport.yml` and both jobs of
`matching-cassandra.yml` before integrating. Prefer removing the override
once an upstream release passes those controls without local modifications.
