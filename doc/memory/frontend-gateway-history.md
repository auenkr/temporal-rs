# Public workflow history cursors across Frontend replacement

## Reproduction

On disposable Actions PostgreSQL storage set EVALS_SCENARIO=frontend_gateway
and GATEWAY_HISTORY_SWAP=true with both server binaries. Run Go Frontend
first, Rust second on fresh databases, retaining gateway-go.json. The
fixture requires loopback SQL port 5432 and Go History and Matching.
It runs after [namespace pagination](frontend-gateway-pages.md), with the
system Worker stopped. The existing gateway settings apply to both
implementations. The original implementation is restored before the
authentication and quota checks. Normal gateway runs omit these swaps.

Each arm uses the SDK to start an unpolled workflow on a unique queue in
gateway-pagination, signal it seven times in order and terminate it. The
closed run provides a fixed event sequence. The SDK all-event iterator
must return contiguous IDs starting at 1, all seven signal names in order,
a start event and a termination event. Its close-only iterator must return
only that same termination event.

## HTTP and process checks

The public history endpoint receives the exact run ID, maximumPageSize=2,
noPayloadShorthand and an explicit filter. The test decodes full protobuf
JSON and compares every event with the SDK using proto.Equal. A repeated
cursor, incomplete traversal, extra event, duplicated event or mismatched
event fails the check. Page counts are measured because storage batches
can span multiple events.

First traverse the original Frontend from page one to exhaustion. Save
the first page and replay its exact nextPageToken through the successor.
Only Base64 and URL encoding are applied. The trace records SHA-256
digests instead of token contents. A fresh SDK client on the successor
checks both filters again. An independent HTTP close-only request on
each Frontend must return exactly one matching event with no continuation.

The cluster helper stops and waits for the old Frontend before starting
the replacement. Verify the executable and PID change, unchanged History
and Matching PIDs and continued absence of the system Worker. ServiceEnv,
TLS, metrics and startup checks retain the combined base's behavior.

This covers forward pagination of a closed live-store history with no
concurrent appends, long polls, archive fallback or History replacement.
Each direction uses its own workflow. Cursors stay within one database.

## Evidence

[Actions 52625089471](https://github.com/auenkr/temporal-rs/actions/runs/52625089471)
at 6b0872471 passed on combined base 63268ed66.
[Artifact 18188383315](https://github.com/auenkr/temporal-rs/actions/runs/52625089471/artifacts/18188383315)
contains both traces and reports. The original controls and both handoffs
returned 10 events in pages of 3, 2, 2, 2 and 1, ending without a token.
The initial three events demonstrate why a requested size of two must
not be treated as a hard event count. Every event matched the SDK in
order with no omissions or duplicates. Both HTTP and SDK close filters
returned exactly one termination before and after each swap.

| Direction | Workflow run | Frontend PIDs including restoration | History / Matching PIDs |
| --- | --- | --- | --- |
| Go to Rust | 01a2c3ea-1858-7021-8c02-df7bb51a9778 | 23322 → 23340 → 23357 | 23179 / 23163 |
| Rust to Go | 01a2c3ea-4702-710d-bd12-15f9fc0f0520 | 23677 → 23715 → 23731 | 23549 / 23533 |

The saved cursor digest prefixes were 6903073225b066c6 and
cbd0537ca8f1da61 respectively. All four request digests matched the
same-run control in each direction on log inspection. The automated
check requires exact saved bytes and event equality. Subsequent cursor
encodings may differ as long as traversal stays correct.

Pick 597e4c243 above the combined base. The temporary dispatcher was
removed after launch. No runtime change was needed.
