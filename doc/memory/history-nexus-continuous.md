# Continuous public Frontend TLS during History replacement

The [manual comparison](../../.github/workflows/history-nexus-continuous.yml) extends the [combined lifecycle](history-nexus-both-https.md). It enables native Frontend HTTPS and public gRPC TLS at process launch. The original SDK client uses TLS for namespace setup and cold Go readback. Health, membership and HTTP/2 authority probes also use verified public TLS. The separate live SDK client and HTTPS callback client still validate the loopback IP and test CA.

The disposable configuration copies the pinned template and gives only the Frontend client root its own environment setting. The embedded template normally shares TEMPORAL_TLS_SERVER_CA_CERT with internode clients. Setting it globally would also change internode transport. Only Frontend receives its server key. The external receiver uses a distinct leaf. Go Matching and system Worker remain fixed. The fixture leaves internode RPCs unchanged.

For each original and successor pair, the fixture reads temporal-system over HTTPS before stopping History, after reaping it with no successor yet running, and after the replacement passes membership and executable checks. It checks the exact same connection and a separate fresh verified handshake at each stage. The held connection must be reused after the first request. Each fresh connection must avoid session resumption. The leaf and Frontend PID must stay unchanged. The workflow compares that PID with the executable-verified startup report. Callback delivery follows successor readiness. Cold Go readback runs with the same Frontend.

The probes sample the outage at three points. They do not establish a zero-interruption latency bound, callback acceptance while History is absent, mutual TLS, certificate rotation or external ingress.

## Results

[Actions 52582562245](https://github.com/auenkr/temporal-rs/actions/runs/52582562245) passed at 331f232c2a50dcf4ed2607910c1544482dfd4f12 from main b4d3a0548 with pinned Go 6f1263af4e13f70502187053004d4680d582e043. Pick 5aad09e40 above the combined HTTPS changes. Skip temporary dispatch commits. No runtime edits.

| Frontend | Job | Artifact | SHA-256 |
| --- | --- | --- | --- |
| Go | 162702996276 | 18172181421 | 1aa52412f07ece04bcdbe68cde59d9eca23f64818a37fd40fc931029dbbec84b |
| Rust | 162702995821 | 18171721392 | d53fc7e9fd08330e21cd9ed01e3c054143cb4c3d48596b448b4d0d6eef1780cc |

Both Frontends passed Go → Go, Rust → Go, Rust → Rust and Go → Rust. All eight held connections survived. All 24 fresh connections passed, including eight while History was stopped. Each pair retained its startup Frontend PID and leaf. The separate baseline and candidate databases each start their own cluster.

All 48 completions and eight inherited single-attempt cancellations passed. The 192 rejected callback requests left SQL unchanged. All 32 outbound certificate controls recorded one ClientHello, zero HTTP requests and backoff. All 16 inbound certificate controls failed as expected. Both jobs passed the live and cold outcome checks and removed disposable certificate material.
