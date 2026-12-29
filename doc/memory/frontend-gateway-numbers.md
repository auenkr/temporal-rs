# Public HTTP integer and enum query conversion

The paired `frontend_gateway` scenario builds on the [boolean probes](frontend-gateway-booleans.md).
Use disposable Actions databases with Go History and Matching. Run pinned
Go first so the Rust Frontend can compare its observations to gateway-go.json.
The gateway fixture stops Worker before making the HTTP requests.

## Conversion rules

The Go server at 6f1263af4e13f70502187053004d4680d582e043 uses
[grpc-gateway query.go](https://github.com/grpc-ecosystem/grpc-gateway/blob/v2.30.0/runtime/query.go).
Integer fields use decimal ParseInt or ParseUint at the descriptor width.
An encoded plus sign is legal on signed inputs. A literal plus in a URL
decodes to a space. Signs on unsigned inputs are invalid. Syntax and range
errors have distinct messages. The binder checks the unsigned magnitude
before applying signed bounds, including the minimum negative value.

Enum conversion accepts the exact protobuf name or a registered number.
On the pinned 64-bit runner the numeric path parses a signed machine integer
and narrows it to int32 before descriptor lookup. Consequently 4294967297
selects value 1, while 9223372036854775808 fails before narrowing.
The gateway uses the proto field name in errors even with a JSON query key.
A bad repeated element gets the list error prefix.

## Scope

* Ten ListNamespaces pageSize cases exercise int32 syntax, both overflow
  directions, encoded plus, zero and leading zeros.
* Nine DescribeTaskQueue taskQueueType cases and one repeated taskQueueTypes
  case check enum admission and exact errors. Successful requests establish
  acceptance only. They do not identify the selected queue partition.
* The Rust query_integer_bounds test covers signed and unsigned 32-bit and
  64-bit limits. HTTP coverage here is GET int32 and enums. The conversion
  also applies to DELETE query values. Path parameters, JSON request bodies,
  host checks, quotas and authentication retain their existing handling.

## Evidence

[Actions 52613867376](https://github.com/auenkr/temporal-rs/actions/runs/52613867376)
at 197f0996d ran all three arms with the same client and separate databases.
[Artifact 18183358184](https://github.com/auenkr/temporal-rs/actions/runs/52613867376/artifacts/18183358184)
retains reports, traces and the Go snapshot. Restoring only http_api.rs from
3b85d7234 reproduced both divergences. Original Rust accepted enum 99 with
HTTP 200 and rejected 4294967297 with 400. Go and fixed Rust returned 400
and 200 respectively. For pageSize=1.5 the original returned a generic
invalid digit message. Go and fixed Rust returned HTTP 400 with code 3 and
the same field-qualified ParseInt syntax error.

The paired comparison, prior gateway checks and Rust bounds test passed.
The job failed only on rustfmt. Commit 8c4a97757 applies the runner's
formatting diff to ed4a1b3b3.
[Actions 52615382367](https://github.com/auenkr/temporal-rs/actions/runs/52615382367)
passed gofmt and rustfmt on the corrected files without rerunning services.
Both temporary workflows were removed after dispatch.
