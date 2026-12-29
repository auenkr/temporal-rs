# Nexus HTTPS callback during a History outage

[Run 52585939916](https://github.com/auenkr/temporal-rs/actions/runs/52585939916) used 5f0e38d893390bf7bea6474a73f7f2abc2b1b429 with Go 6f1263af4e13f70502187053004d4680d582e043. Pick 418c2b517 above [continuous TLS](history-nexus-continuous.md). Skip temporary trigger and restoration. The [manual workflow](../../.github/workflows/history-nexus-stopped.yml) changes only the evaluation. Go Matching and system Worker stay fixed.

| Frontend | Job | Artifact | SHA-256 |
| --- | --- | --- | --- |
| Go | 162714717555 | 18172852488 | 82739c90289190e7bd4480e2b67fd61daa86f0c83cf01a31f2afd27228db0e19 |
| Rust | 162714718031 | 18171174456 | d5f34d6edbdc31ad5c2cfe8d11d729ca7ed56b7cd8f03b1974a501ff106293f9 |

## While History was stopped

For Go → Go, Rust → Go, Rust → Rust and Go → Rust on each Frontend, the fixture reaped the only History process and checked its absence before and after one valid success POST. The HTTPS listener stayed active. All eight responses were HTTP 503 with no Nexus-Request-Retryable header. The execution, current pointer and CHASM node snapshot remained unchanged. The sender waited for a verified response before starting the successor. A client timeout would fail the probe.

## After recovery

The same operation, original URL, callback token, operation token, state and payload were submitted again through the same request builder after successor readiness. All eight retries returned 200. In each case the record version advanced from 3 to 4 and transition count from 2 to 3. A duplicate returned 400 without another change. Live and cold Go reads by explicit and current run agreed on the expected success result. Cold SQL matched the post-retry snapshot. The full sibling, cancellation, certificate and connection continuity checks stayed enabled.

This demonstrates one persisted outcome per tested operation with an explicit sender retry. It does not measure automatic retry policy, compare response bodies, or cover failure and cancellation submissions during the outage. The other callback outcomes are submitted after readiness.
