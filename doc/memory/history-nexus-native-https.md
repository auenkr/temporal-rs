# Native Frontend HTTPS for Nexus callbacks

## Deployment

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 wraps its public HTTP listener with the Frontend server TLS profile in service/frontend/http_api_server.go. Rust selects the same profile in [http_api.rs](../../rust/crates/temporal-server/src/services/frontend/http_api.rs) and accepts TLS directly in [https.rs](../../rust/crates/temporal-server/src/services/frontend/http_api/https.rs). Neither path requires a terminating proxy. Internal Frontend selects the internode profile and is outside this test.

Enable the HTTP port and configure the public Frontend certificate chain and private key. The embedded templates expose TEMPORAL_TLS_FRONTEND_CERT and TEMPORAL_TLS_FRONTEND_KEY. Advertise a reachable HTTPS URL in nexusoperation.callback.endpoint.template whose hostname or IP is covered by the certificate SAN. The sender must trust the issuing CA. Changing the template alone cannot enable TLS. The public gRPC listener shares the server profile, so its clients, including service clients and probes, also need compatible trust and transport settings.

## Disposable comparison

[Manual workflow](../../.github/workflows/history-nexus-https.yml) uses the existing nexus_inbound scenario. Each arm advertises https://127.0.0.1:7243/namespaces/{{.NamespaceName}}/nexus/callback during capture. The original Frontend stays up across History replacement. The fixture then restarts the same Frontend implementation with a one-day loopback leaf and key for the callback window. A trusted gRPC health check gates delivery. The HTTPS client requires TLS 1.2 or later, verifies the IP and chain on every response and refuses redirects. Separate handshakes require a hostname error for 127.0.0.2 and an unknown-authority error with an empty root pool.

The live outcome checks use a separate trusted gRPC SDK client. The fixture restores the original plaintext profile before cold Go History readback. This isolates callback delivery from cluster bootstrap and does not demonstrate continuous cluster-wide TLS. The earlier [successor comparison](history-nexus-successor-rust.md) used HTTPS for outbound History calls and HTTP for incoming callbacks. This evaluation uses HTTP for the external operation receiver and HTTPS for inbound callbacks. It excludes mutual TLS, remote forwarding, rotation, external ingress and requests in flight at replacement.

## Verified result

[Run 52577656805](https://github.com/auenkr/temporal-rs/actions/runs/52577656805) passed at ceb345262422d7033152933a35a18de57bb23f04. The reusable change is bd72edac1 after f70a4a128. Skip the temporary trigger and restoration. No runtime changes.

| Frontend | Job | Artifact | SHA-256 |
| --- | --- | --- | --- |
| Go | 162686006948 | 18169636221 | c30d07a547f9d1e6d811dca9d1ab000a595d90880e6e663baf1bc76db3b64d05 |
| Rust | 162686007574 | 18168998891 | b919745e603860be46e72dffc0e746e3ea4c9d8f1eb606d3806e19de994287be |

Both Frontends passed Go → Go, Rust → Go, Rust → Rust and Go → Rust History replacements. Each pair returned 15 verified HTTPS responses across succeeded, failed and canceled operations. Each valid completion returned 200 and advanced the SQL version from 3 to 4 and transition count from 2 to 3. Wrong namespace, malformed token, duplicate and alternate route each returned 400 with the snapshot unchanged. Sibling snapshots, explicit and current run outcomes, and cold Go readback matched. Across both jobs this gives 24 accepted completions, 96 rejected requests and 16 separately rejected TLS handshakes. Both certificate cleanup steps passed.
