# Public HTTP timestamp query compatibility

The pinned Go server uses grpc-gateway v2.30.0
[parseMessage](https://github.com/grpc-ecosystem/grpc-gateway/blob/v2.30.0/runtime/query.go)
for message-valued query fields. It calls time.Parse with time.RFC3339Nano
for google.protobuf.Timestamp, then validates the converted UTC instant.
The gateway uses the same "before 0001-01-01" error for both out-of-range
directions. Its separate google.protobuf.Duration case calls time.ParseDuration.

## Matching-times probes

Run the paired frontend_gateway scenario on disposable Actions databases,
with Go first. Keep gateway-go.json for Rust. Both matching-times route
prefixes are exercised with a missing namespace. A standard timestamp pair
establishes the handler's NotFound response. Matching that response proves
the query passed binding. No schedule is created or executed.

Thirteen additional cases alternate start_time and endTime. They cover a
bad year, empty input, invalid day, missing zone, leap second, both UTC
range violations, a duration in a timestamp field, a single-digit hour,
comma fraction, extra fractional digits, a percent-encoded positive offset
and a 24-hour offset. The client derives errors using Go time.Parse and
compares HTTP status, gRPC code and message. A separate Rust test verifies
the normalized UTC instant and nanoseconds.

## Parser boundary

The gateway calls a dedicated RFC3339Nano entry point on the existing
Go-compatible parser, normalizes to UTC and checks bounds before protobuf
JSON decoding. SQL cursor parsing keeps its RFC3339 layout, original offset
and existing driver choices. The pgx patch 441a05575 applies cleanly over
this change. The branch builds on a7e397966 without that separate patch.
JSON bodies, path variables, authentication, host checks and quotas are
unchanged.

## Evidence and duration coverage

[Actions 52616210497](https://github.com/auenkr/temporal-rs/actions/runs/52616210497)
at 86b4c13b6 passed. [Artifact 18186785331](https://github.com/auenkr/temporal-rs/actions/runs/52616210497/artifacts/18186785331)
retains three reports, traces and the pinned Go snapshot. The original arm
restored only http_api.rs from a7e397966. It returned HTTP 400 for a
single-digit hour, comma fraction and +24:00 offset. Go and fixed Rust
reached the same HTTP 404 namespace lookup in all three cases. For "bad"
both now return HTTP 400 code 3 with the exact Go field and layout.
All thirteen cases, the control, previous gateway checks, normalization,
descriptor inventory, three cursor tests and formatting passed.

The recursive compiled GET/DELETE input inventory found only start_time
and end_time of ListScheduleMatchingTimesRequest among Timestamp and
Duration fields. There is no public duration query field in these bindings.
The 1h30m case verifies rejection as a timestamp only. No duration parser
was added. Revisit this inventory when API descriptors change.

Pick 1ff562b7b on top of the numeric gateway work. The temporary workflow
was removed after dispatch.
