# Outbound standalone Nexus HTTPS interoperability

[Actions 52570239083](https://github.com/auenkr/temporal-rs/actions/runs/52570239083) passed on 494980fb2, job 162660113682, artifact 18165657689. Go was pinned to 6f1263af4e13f70502187053004d4680d582e043. Take evaluation 1cbe1132c on 4cae1b569 and skip the temporary trigger and restoration. The manual caller is history-nexus-tls.yml. No service runtime or production verification setting changed.

## Trust and isolation

The disposable Ubuntu runner creates two one-day test CAs and three server certificates under RUNNER_TEMP with restrictive permissions. Only History in the nexus_external_tls scenario receives SSL_CERT_FILE pointing to a copy of the public CA bundle plus the local test root. The system trust store is untouched. Both implementations use their regular HTTP clients. The receiver requires TLS 1.2 or later on IPv4 loopback. There is no verification bypass.

OpenSSL checks each leaf against its own issuer and intended IP. The trusted leaf has a 127.0.0.1 IP SAN. One control uses the same issuer with a 127.0.0.2 SAN. The other has the correct IP and a different test issuer. OpenSSL must reject both controls for the actual address with the configured roots. The workflow removes CA keys immediately after issuance and removes the disposable directory in an always step, which passed. The artifact includes reports and traces only.

## Observations

Go → Go, Rust → Go, Rust → Rust and Go → Rust each reached the trusted receiver four times over HTTPS. Each pair delivered one asynchronous start, one synchronous start, one cancellation and one request returning HTTP 307. No redirect was followed. For each invalid certificate the original History made one observed ClientHello, sent zero HTTP requests and reported backoff after the first failed attempt with a next attempt time. The fixture terminates those controls before retry.

The original History performed HTTPS delivery before replacement. The successor handled replay and completion using the existing [external scenario](history-nexus-external.md). All pairs recorded database versions 3 → 5 → 6 → 7 and transitions 2 → 4 → 5 → 6 with one acknowledged cancellation, zero observed replay deliveries and matching cold Go readback.

This covers outbound server-authenticated TLS with test roots on Linux. Completion used the direct History RPC. Inbound HTTPS, client certificates, live certificate rotation, TLS protocol negotiation parity, DNS names and exact certificate error text remain outside this comparison.
