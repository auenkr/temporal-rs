# Nexus HTTPS in both directions across History replacement

[Actions 52579850656](https://github.com/auenkr/temporal-rs/actions/runs/52579850656) passed on a9bf00ec7c12c4be08a4413e8a54c7f0db4e47ad from main b4d3a0548 with pinned Go 6f1263af4e13f70502187053004d4680d582e043. The incremental change is 5162c731e above the [native HTTPS prerequisite](history-nexus-native-https.md) present in d9194039f. Skip temporary trigger and restoration. No runtime edits.

| Frontend | Job | Artifact | SHA-256 |
| --- | --- | --- | --- |
| Go | 162693627780 | 18170556115 | b4afef7e3887cf35a48c730896ebeba92448fc5d2cd7fe668a26e869a627b701 |
| Rust | 162693627098 | 18170272205 | 2b9faa1450226cd643992482bc274d5a2b66fda194e0be7ef75a10c78ae45f26 |

The [manual workflow](../../.github/workflows/history-nexus-both-https.yml) runs Go → Go, Rust → Go, Rust → Rust and Go → Rust History replacements for each Frontend. Go Matching and system Worker stay fixed. The two loopback servers use distinct one-day leaves under the same test CA. History delivers three HTTPS starts before and three after each swap. Each successor also cancels an inherited operation once over HTTPS. The receiver captures the advertised callback URL and token. The fixture posts succeeded, failed and canceled outcomes for both sets through native Frontend HTTPS.

Across eight pairs the jobs verified 48 accepted callbacks and 192 rejected requests with unchanged SQL. Inherited cancellations advanced SQL versions 3 → 5 → 6 and transition counts 2 → 4 → 5. Other operations advanced 3 → 4 and 2 → 3. Trusted live gRPC, sibling checks and cold Go readback agreed. All 32 outbound wrong-IP and foreign-issuer controls observed one ClientHello, zero HTTP requests and backoff. All 16 inbound wrong-IP and unknown-authority handshakes failed as expected. Both cleanup steps passed.

The Frontend stays stable across History replacement, then restarts with its shared public HTTPS and gRPC TLS profile before callback delivery. The fixture restores plaintext before cold readback. The sender waits for the TLS window. This covers both directions on the same operations, with no claim about continuous TLS availability, concurrent delivery during restart, mutual TLS, remote forwarding or rotation.
