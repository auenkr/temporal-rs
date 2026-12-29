# Public gateway pagination query bytes

The [pinned grpc-gateway conversion](https://github.com/grpc-ecosystem/grpc-gateway/blob/v2.30.0/runtime/convert.go)
tries padded standard Base64 followed by padded URL-safe Base64. Both
ignore CR and LF and allow nonzero unused trailing bits. If both fail,
the URL decoder supplies the byte offset in the original decoded query
value. In particular, an encoded plus is data while a literal plus in
form encoding becomes a space. A complete four-character group can
legitimately end without padding.

The Rust binder normalizes protobuf bytes query fields to standard Base64
before reflection. It uses the already locked base64 0.22.1 crate directly
and reconstructs Go's error offset only on failure. This leaves JSON and
path decoding, opaque token contents, page size, request limits, host
checks, auth and quota handling in their existing layers.

## Reproduction

Use frontend_gateway on disposable Actions PostgreSQL databases. Keep
gateway-go.json from the Go arm. The page fixture requires Actions and
loopback SQL on port 5432. It uses the Go SDK WorkflowService client to
register gateway-pagination alongside temporal-system in a fresh fixture.
The SDK's unpaged namespace list is the order and identity reference
within each arm. UUIDs can differ across databases.

At pageSize=1 the HTTP client URL-encodes the previous HTTP response's
token for /api/v1/namespaces. The SDK submits those same bytes over gRPC.
Compare each namespace name and ID, page count and exact next token,
including the empty terminal response. Retry the first continuation on
/cluster/namespaces with next_page_token using URL-safe encoding and a
line-wrapped encoding. A random UUID need not use a distinguishing
alphabet character, so a Rust test also checks fixed vectors for both
alphabets and trailing bits.

The eight malformed cases use the system cursor for deterministic
truncation and suffix errors plus invalid padding, mixed alphabets,
whitespace and punctuation. The client derives exact HTTP 400 code 3
messages using the Go standard library. This covers SDK gRPC and direct
HTTP requests, without invoking a CLI binary or testing cross-database
cursor transfer.

## Evidence

[Actions 52622255193](https://github.com/auenkr/temporal-rs/actions/runs/52622255193)
at 9c313692d passed. [Artifact 18186064936](https://github.com/auenkr/temporal-rs/actions/runs/52622255193/artifacts/18186064936)
contains the three reports, traces and pinned Go snapshot. All three arms
reported page counts 1, 1, 0 with identical HTTP and SDK cursor bytes
within each arm. With only http_api.rs restored from 6b2e79b45, Rust
returned HTTP 200 for both truncated tokens. Go and fixed Rust returned
400 with offsets 20 and 23 respectively. The bad character after a CR/LF
pair was reported at byte 6. Alternate encodings, all eight error cases,
fixed vectors, existing gateway controls and formatting passed on the
corrected candidate.

Pick c4357ad03 above the gateway fields work. The isolated workflow was
removed after dispatch.
