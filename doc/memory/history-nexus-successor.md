# Trusted Nexus HTTPS delivery by replacement History

[Actions 52573126785](https://github.com/auenkr/temporal-rs/actions/runs/52573126785) passed at a8f8b3c07, job 162670154842, artifact 18165969226. Go was pinned to 6f1263af4e13f70502187053004d4680d582e043. Apply evaluation 5917430c8 after 8ba892308. Skip the temporary trigger and restoration. The manual workflow is history-nexus-successor.yml. There are no service runtime changes.

## Ownership and transport

The [earlier TLS fixture](history-nexus-tls.md) covered outbound requests before replacement. This comparison keeps the same ephemeral CA and certificate verification. For each pair the original History issued three trusted HTTPS starts. After stopping it and verifying the replacement PID and executable, the test checked unchanged SQL for those three runs. Only then did it request cancellation for an inherited operation through the stable Go Frontend. The replacement delivered that cancellation over HTTPS to the original endpoint and issued three new HTTPS starts. It remained the owner throughout callback processing.

| History | Original PID | Replacement PID | Go Frontend PID | Replacement HTTPS starts / cancels |
| --- | --- | --- | --- | --- |
| Go → Go | 25184 | 25289 | 25038 | 3 / 1 |
| Rust → Go | 25903 | 25987 | 25762 | 3 / 1 |
| Rust → Rust | 26372 | 26461 | 25762 | 3 / 1 |
| Go → Rust | 26856 | 26970 | 25762 | 3 / 1 |

Both owners in every pair also attempted connections to the wrong-IP and foreign-issuer servers. Each of the 16 controls observed one ClientHello, zero HTTP requests and a first-attempt backoff. The certificate cleanup step passed.

## Completion and persistence

All six operations per pair completed through real **HTTP** POSTs to the namespace-scoped callback URL on the Go Frontend, using tokens captured from the HTTPS requests. Each group of three covered success, failure and cancellation. Across 24 accepted callbacks there were 96 HTTP 400 responses for wrong namespaces, malformed tokens and duplicate callbacks on both routes. Each rejection preserved the SQL snapshot. The test also checked sibling operations, exact terminal protobuf outcomes for current and explicit runs and fresh Go History readback.

The inherited cancellation had one acknowledged attempt with the original endpoint ID, operation token, reason and request ID. SQL versions moved 3 → 5 → 6 and transition counts 2 → 4 → 5. The other five operations per pair moved 3 → 4 and 2 → 3. The successor-created canceled case received a canceled completion without a separate cancellation request.

The scope is outbound HTTPS and inbound HTTP on disposable loopback with Go Frontend, Matching and system Worker. This does not test inbound TLS, a request in flight at replacement, lost acknowledgments, certificate rotation or mutual TLS.
