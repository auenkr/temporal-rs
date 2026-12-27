# Direct History inspection takeover

Based on c3572bfa and Go 6f1263af. Existing handoff checks membership for an
explicit shard and a workflow separately. On a single host all four shards
are present, so membership alone cannot prove routing precedence. The new
fixture pairs invalid shard 5 with each half of the workflow key (must fail)
and then both halves (must succeed). It picks shard 3 using pinned Go's hash
and independently checks the execution row. This does not prove multi-host
forwarding or that the host hashed to 3 rather than another valid local shard.

The closed workflow makes storage usage independent of elapsed time. Compare
explicit force-reload and current-run skip-reload snapshots against each other,
the persisted next event and CHASM root, and the same run after each takeover.
The Go control repeats Go twice; the mixed leg runs Rust -> Go -> Rust. Only
History may change PID; SwapHistory checks the replacement executable. Trace
each direct RPC on 7234, and require increasing SQL ranges at each phase.
The SDK and Go Frontend are used for setup and cluster readiness only.

Look for workflow `History inspection takeover`, artifact `history-inspection`,
three inspection phase lines per side and both passed manifests. These are
fixture expectations, not a verified Actions result.
