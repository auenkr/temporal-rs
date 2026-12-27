# Concurrent reactivation and cold sender caches

The sender's successful-revision cache is not an in-flight lock. Concurrent updates for different workflows can all issue signals before the first success is cached. After a History restart the cache is empty again. Correctness therefore depends on durable request-ID deduplication at the version workflow, not on a single outbound RPC.

The original `history_reactivation_concurrent` seeded Go Matching with DRAINED `fleet:member` revision 77. Six distinct workflows pin concurrently. A loopback gRPC barrier holds all six real History sends before forwarding any, then releases them to the same History receiver. Every response must link to that receiver's actual run and the same signaled-event request ID. Only the connection-routing overlays are retained in the disposable build; no status faults, sender timeouts, or injected retries run here.

Each fresh History process repeats the six-way race with new senders and the **same** receiver run and revision. Before each replay and after each wave, verify every persisted pin, exactly one stored request ID, signal count one, and one attributed `reactivate-version` event. Compare the sorted direct RPC traces and ordered readbacks. Sorting removes only concurrent completion order. This tests sequential host replacement, not simultaneous independent History hosts or mixed-revision ordering.

## Actions evidence, 2026-12-27

Isolated run `52072623287`, job `161010688953`, passed at `5f0c21798eca1a3e9c79372ec2d24d91f63b1245` against Go `6f1263af`. Only the concurrent workflow ran. Artifact `17961792531` (`history-reactivation-concurrent`, three days), SHA-256 `8fb40bc09f86724ed110298545fb651903f3d9608895ef478300b9f5b0b23447`.

Go → Go → Go (PIDs 21171 → 21281 → 21362) and Rust → Rust → Go (21516 → 21605 → 21645) both produced 6, 12, 18 cumulative pins with one signal throughout. All 18 sends per side used `cda558b6-98d0-5e94-a5ff-839e04f17458`. No production change was needed.

## Mixed-ID positive control

The extended race seeds separate workflow queues for revisions 77–80 of the same DRAINED version. Six revision-77 pins and one each for 78, 79 and 80 must reach the barrier together on every wave. Check the exact 6:1:1:1 request-ID distribution and each response's own request reference. These are production sends, not rewritten IDs. Their payload contract is absent input and header, name `reactivate-version`, identity `history-service`; this does not test arbitrary nonempty application payloads.

Require four durable IDs, signal count four and exactly one matching history event per ID. Compare complete signal attributes and preserve the first wave's ID-to-event mapping before and after both replays. Event order may differ between independent databases. The receiver stays passive: this tests History persistence, not deployment workflow processing or revision ordering.

Isolated Actions run `52074713032`, job `161017308550`, at `f7e70172` passed formatting but failed eval compilation: `len(concurrentRevisions)` is a typed `int` while the atomic arrival counter returns `int32`. Commit `5083002a` converts the counter reads to `int`.

The corrected comparison passed on 2026-12-27 in Actions run `52075515608`, job `161019877198`, at `14e1937bd49c530dc272a356a240eb69b0e9a778`. Manual dispatch returned HTTP 403, so a push naming the comparison step triggered the run without changing any eval code or assertions from `5083002a`. Artifact `17962518090` (`history-reactivation-concurrent`, three days), SHA-256 `00bcb80b50cf664cc00b1a14417a930e307d18e2692a5cb92d01c32ce6aba939`.

Go → Go → Go (21557 → 21665 → 21733) and Rust → Rust → Go (21909 → 21997 → 22040) both recorded 9, 18, 27 cumulative pins and exactly four signals throughout. All 27 sends per side succeeded; the 6:1:1:1 multiplicities, response references, absent input/header, complete signal attributes, stored IDs and original event mapping passed. Sorted RPC traces and readbacks matched. No production change was needed.
