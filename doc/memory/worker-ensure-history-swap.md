# Ensure retries across History replacement

[Actions 52515103304](https://github.com/auenkr/temporal-rs/actions/runs/52515103304)
passed at `a3a911b6a9ae71db1079886491e6a9a7144a128e` on `6775d835a`.
The follow-up retains runner formatting. Only the evaluation driver and
workflow changed. Both jobs used Go Frontend and Matching pinned at
`6f1263af4e13f70502187053004d4680d582e043`.

| Artifact | Activity Worker | History replacement | Verified PIDs |
|---|---|---|---|
| [18141884644](https://github.com/auenkr/temporal-rs/actions/runs/52515103304/artifacts/18141884644) | Go | Go → Rust | 30064 → 30501 |
| 18141884644 | Rust | Rust → Go | 30501 → 30992 |
| [18141723439](https://github.com/auenkr/temporal-rs/actions/runs/52515103304/artifacts/18141723439) | Go | Rust → Go | 30557 → 31025 |
| 18141723439 | Rust | Go → Rust | 31025 → 31520 |

The probe used six-second retry intervals. At pending attempt seven the
driver verified the prior heartbeat count 6, timestamp and retryable failure
through both Frontend and PostgreSQL. It stopped History gracefully and
required protobuf equality of the complete ActivityInfo while History was
absent. After ring removal it started the other binary, verified a new PID
and executable, and checked unchanged Frontend and Matching PIDs.

All 28 pending attempts across the four cases matched durable state.
Attempt eight had a newer heartbeat timestamp under the successor. Each
history linked one schedule, final start and non-retryable NoProgress
failure at eight. The successor stayed in place through cleanup with zero
pending activities and no SQL activity row. Outcome traces matched the
[retained fixed Go baseline](worker-ensure-live.md) byte for byte.

The separate SELECT-only visibility fixture stayed unchanged. Namespace ID
and registration nonce checks remained in force. No system Worker service
or deletion workflow ran. This covers graceful History replacement during
backoff. It excludes process crashes, swaps during an in-flight RPC,
activity Worker replacement and Rust Frontend or Matching.
