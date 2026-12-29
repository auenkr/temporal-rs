# Scoped per-job restore selection

The explicit build_targets constructor resolves a nonempty set of dedicated local target names at startup. One immutable map pins UUIDs to providers. Both refresh and completion select by job namespace UUID and recheck the registry name, state, locality and cluster before using the provider. Unknown IDs cannot expand the set. build_scoped delegates with a single target. Stock build still supplies None. The system queue, control namespace, batch and replication restrictions remain in place.

[Paired run 52566484287](https://github.com/auenkr/temporal-rs/actions/runs/52566484287/job/162647017590) on 14d0a28a2 used Go 6f1263af4e13f70502187053004d4680d582e043, fresh PostgreSQL databases for each side and one scoped Worker per side. Artifact 18163814178 separates route-go and route-rust. The old harness printed a second implementation label even though neither path starts a replacement. Activity and workflow task identities establish ownership.

| Case | Go PID 31492 | Rust PID 31766 |
| --- | --- | --- |
| Each namespace given the other's restore ID | NamespaceRestoreStopped twice | NamespaceRestoreStopped twice |
| Second namespace processed first | 3 processed, 0 skipped | 3 processed, 0 skipped |
| First namespace processed next | 1 processed, 0 skipped | 1 processed, 0 skipped |
| Valid third job outside explicit scope | No submission | InvalidArgument |

The Go overlay scopes polling and checks visibility and Admin calls. Go's own component selects the namespace. The Rust overlay calls build_targets directly. Both use the original Operator job inputs and reuse workflow IDs across namespaces. The test checks nonretryable activity failures, exact scheduled inputs, first attempts, memo and result, target closure with advanced config version, unchanged running siblings and pending original system jobs. Rust additionally rejected empty, duplicate, system, control and missing target configurations. Timings were 6.80 s and 9.14 s.

Review identified a retry mismatch if a pinned namespace disappears. The selector now shares the provider's existing error conversion. [Focused run 52568206337](https://github.com/auenkr/temporal-rs/actions/runs/52568206337/job/162653015648) on 066bead40 passed restore_target_lookup_retry_policy and rustfmt. Missing namespace stops with NamespaceRestoreStopped and unavailable remains retryable. This was a focused error conversion test. The paired run preceded that change. Neither test deletes a live namespace, exercises simultaneous activity races, enables automatic polling or covers global failover.

Use the manual worker-restore-live.yml routing choice. Integrate the cumulative branch delta over 6c7c6e7a3 to retain only manual dispatch.
