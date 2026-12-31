# Standalone Nexus header normalization

From 940b25613 the Frontend audit found an API difference in
StartNexusOperationExecution. Pinned Go 6f1263af4 uses strings.ToLower on
each key before checking disallowed keys, total UTF-8 bytes and prefixes
in chasm/lib/nexusoperation/validator.go. The configuration converters also
use strings.ToLower. Rust str::to_lowercase expanded U+0130 to i plus a
combining dot and applied contextual final sigma. Go maps U+0130 to i and
capital sigma to ordinary lowercase sigma independently of adjacent text.

Commit cf1f3ad24 shares the existing callback validator's per-character
mapping through temporal_common::go::to_lower. Standalone header validation
and the configured Nexus key and prefix lists now use this same mapping.
The byte limit, disallowed list and feature guards are unchanged.

[Focused Actions 52976552405](https://github.com/auenkr/temporal-rs/actions/runs/52976552405)
checked out cf1f3ad249547d7cadd939a567100b9e4de8a987 from a separate
verification branch. The live_business_ids fixture exercised pinned Go
Frontend and then production Rust Frontend against the same Go History and
PostgreSQL. Both accepted X-İ plus 8189 value bytes and Describe returned
only x-i with the complete original value. One extra byte produced the
same InvalidArgument size error. Request-Tİmeout produced the same reserved
key error with original spelling. The open business ID checks still passed.

Five standalone Nexus tests and thirteen callback validation tests passed,
including configured prefix matching and Greek sigma normalization. Rust
formatting, changed Go file formatting and Go vet for cmd/evals passed.
The live checks cover the public gRPC header map and persisted operation.
They do not exercise arbitrary Unicode field names over HTTP or resolve
collisions between differently cased keys in one map.
