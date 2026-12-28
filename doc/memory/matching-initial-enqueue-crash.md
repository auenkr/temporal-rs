# Matching replacement with an unacknowledged standalone activity

`6359acc18` added the `delivery-unsent-matching-{from}-{to}-reply` selector on top of `307c6bf0b`. Actions run `52169053302` passed Go → Go. Rust Matching rejected the standalone send with `InvalidArgument` and `missing execution` (see active History transfer logs for job `161319568920`). The Go → Rust job `161319569160` could store the first copy on Go but never reached Rust replay acceptance.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` sends a CHASM component reference without a workflow execution for this activity. Go Matching reads workflow and run IDs with nil-safe getters. `d804f1980` uses default execution fields for a missing execution with a nonempty reference. The existing missing-execution error remains for an absent reference. This change does not validate malformed references.

## Verified on d804f198087a09d7b2d490d3fb25e701a896e0ab

Actions `52171095111` passed all four cases. Matching describe `52171095100` also passed.

| Matching | Job | Matching PIDs | Fixed Go History / Worker |
| --- | --- | --- | --- |
| Go → Go | 161326151745 | 6485 → 6665 | 6484 / 6486 |
| Go → Rust | 161326151401 | 6592 → 6789 | 6591 / 6593 |
| Rust → Go | 161326151700 | 5976 → 6185 | 5975 / 5977 |
| Rust → Rust | 161326151822 | 6951 → 7136 | 6950 / 6952 |

Disposable runner instrumentation holds the original Matching handler after successful enqueue. Before SIGKILL the fixture decodes one PostgreSQL Matching task and checks the pending History transfer against the scheduled CHASM root. It starts a replacement on port 7235 and verifies its executable and sole listener. History retries naturally. The replacement accepts the replay and both stored copies carry stamp 1 and the identical component reference. Scheduled storage remains unchanged.

Each real public poll pair delivered once. The first token matched the stored reference and attempt 1. The second poll returned empty OK while the first attempt was running. Durable versions progressed from 2 scheduled to 3 started to 4 completed with one outcome. Identical and conflicting completion retries returned typed NotFound and left storage unchanged.

Scope is a single partition, non-eager standalone initial dispatch, fixed Go History, sequential polls and a bounded duplicate check. Two physical queue copies are expected here. This does not establish eventual row cleanup or concurrent delivery behavior.

## Integrated verification

At a1f7b1eda, [Matching crash recovery](https://github.com/auenkr/temporal-rs/actions/runs/52350969764) passed all four Matching owner pairs with fixed Go History. [Matching Describe parity](https://github.com/auenkr/temporal-rs/actions/runs/52350949140) also passed. Select matching_crash in history-validity-delivery.yml to run this matrix. It overrides the History replacement options. The check covers duplicate enqueue followed by sequential worker polls on a single partition.
