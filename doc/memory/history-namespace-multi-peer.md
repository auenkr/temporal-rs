# Two namespace receivers and partial retry

Apply the range from `9b52481a8` to the tip of `wip/m2-namespace-multi-peer` after the single-peer change. Only the comparison harness and workflow changed. No production divergence surfaced.

[Actions 52283182900](https://github.com/auenkr/temporal-rs/actions/runs/52283182900) passed at `62c6b9969bfcbe24e93e96655229674e70483b75`. Go job 161688194956 produced artifact 18045860600. Rust job 161688195428 produced artifact 18044224006. The follow-up commit removes the temporary branch trigger.

Each job runs active History against two pinned Go receivers on loopback with separate Postgres databases. Only active History changes language. The standby relay replaces its successful creation reply with FailedPrecondition. A ten-second initial retry interval lets the probe read the persisted Running root with standby FailedRetriable and replica Applied after one attempt each. The healthy peer status remains protobuf-equal through closure and duplicate trigger. Standby's second attempt receives Duplicate. The root resolves both peers as Applied.

Each run observed five replica calls and six standby calls. Transactional triggers restricted to the generated namespace ID counted committed writes on all three databases after each trigger and replay. Shadow match and mismatch gave zero writes. Creation gave one insert, then update gave one update. Stale delivery and every replay left counts unchanged. Both receivers kept version 2 and its updated description.

This verifies one partial failure with two Go receivers. It does not exercise a restart during backoff, Rust receivers, terminal exhaustion or simultaneous failures. Counts cover the comparison window and do not imply exactly-once transport.
