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

## Colliding gRPC names and HTTP/1.1 field validation

[Focused Actions 52978144884](https://github.com/auenkr/temporal-rs/actions/runs/52978144884)
checked out a8a3fe1af6ca9669c7eab05f869afca481e98c89. The verification
branch used live_business_ids=true with EVALS_NEXUS_PREFIX_CASE=true and
a disposable nexusoperation.rejectedHeaderPrefixes setting of ["İ-"].
Five standalone Nexus tests, formatting and Go vet for cmd/evals passed.

StartNexusOperationExecution takes a protobuf map. In six starts per
frontend X-I or X-İ collided with x-i. Both stored one x-i and exactly
one input value, as read through Describe against Go History. Go retained
the uppercase spelling's value once and the lowercase spelling's value
five times. Rust retained the lowercase spelling's value all six times.
Pinned Go ranges over an unordered map and overwrites the normalized key.
Rust's BTreeMap walks sorted keys. No stable winner can be inferred from
Go, so the eval accepts either original value and checks the stored key.

Both charged both normalized entries before collapse. Two three-byte keys
plus two 4093-byte values passed. One extra byte returned InvalidArgument.
The configured prefix rejected I-Probe plus i-probe with one normalized
key in the error. The reserved header and single-entry limits still passed.

The HTTP probe sent literal field names on a loopback HTTP/1.1 connection.
X-I reached the Nexus timeout validation marker. X-İ, X-ΟΣ and X Bad
returned HTTP 400 without that marker. For valid repeated X-Case and x-case
fields in both casing orders, Matching delivered the first wire value to
a real worker and the echo returned HTTP 200. These HTTP results are
separate from protobuf map behavior. HTTP/2 was outside this comparison.
No production rule or byte limit changed.

## Native HTTP/2 dispatch

For a focused reproduction, source evals/scripts/nexus-header-h2.sh in
the live_business_ids Actions job immediately before namespace-smoke.
Remove the disposable nexus-header-tls directory on exit. The script
sets nexusoperation.limit.header.size to 8192 and rejectedHeaderPrefixes
to ["İ-"]. The existing plaintext gRPC starts and HTTP/1.1 controls run
before replacing just the public Frontend with Go and then Rust using
a one-day loopback certificate. Both the worker gRPC client and HTTP/2
client verify that certificate. No proxy or plaintext h2c is involved.

The ordinary HTTP/2 client lowercases valid field names before encoding.
Header.Add with X-Case and x-case builds one ordered slice, so this path
tests repeated values. The separate malformed-name probe writes literal
HPACK fields on fresh ALPN h2 connections. It requires PROTOCOL_ERROR
on stream 1 or on the connection. A timeout, EOF or HTTP error response
does not count. The valid control uses the Nexus timeout error body to
prove that the handler ran.

[Focused run 52979981786](https://github.com/auenkr/temporal-rs/actions/runs/52979981786)
checked out b50ab51d6 via verification commit c2fa8bcbe. Both Frontends
rejected literal X-Case, x-İ and x bad at the protocol layer. Valid h2
requests reached the timeout marker (HTTP 400). All four repeated-field
echoes per Frontend returned 200 and delivered the first value plus
i-probe to the worker. This includes x-case plus its first value totaling
8192 and 8193 bytes, excluding the second value and other fields.

The standalone gRPC start rejected the prefix and the 8193-byte map
on both servers. These settings govern operation creation. Applying them
to incoming HTTP dispatch would break parity. This does not measure the
transport's maximum header list size. Go vet and formatting passed.
No production or configuration guard changes were needed.
