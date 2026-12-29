# Standalone Nexus worker endpoints across namespaces

## Reachability on 4c4ff3482

The public Frontend resolves an endpoint by name and passes its ID and the **source** namespace ID to History. Go Frontend resolves the worker namespace during endpoint registration. Go CHASM sends the request via the endpoint route. The Go HTTP handler takes the current namespace, queue and name from the stored spec. A different registered namespace is valid. The original Rust History rejected that combination at start, cancellation and delivery. Cancellation and delivery also matter for Go-created operations and endpoints updated after start.

The isolated port keeps the source namespace for the operation key, timeout setting and callback reference. Delivery looks up the endpoint again by ID and uses the current worker namespace and queue for Matching. It checks namespace registration and local activity. For a different namespace, the History host authorizer must allow DispatchByEndpoint with no caller credentials. The task and authorization target both use the current spec name. Matching can replace the spec under an existing ID.

## Other guards

- External URL targets remain reachable and unsupported at all three stages. They require HTTP transport, error handling, response limits and timeouts. Do not dispatch external requests as worker tasks.
- Valid links and AllowDuplicateFailedOnly reach separate start guards. Frontend defaults unspecified policies. Unknown enum values are a separate validation concern. Attaching completion callbacks on conflict depends on configured callback kinds.
- A NexusHandler callback can be stored when enabled, while the standalone invocation code only accepts Nexus. The default standalone callback allowlist is empty. Internal and missing variants are rejected during validation.
- Legacy worker OperationError can pass Rust Frontend detail validation. The direct Matching response path still lacks that conversion. A missing start variant is a malformed response.
- Unknown completion and deletion archetypes, mismatched visibility and outbound tasks and unknown pure timer IDs are defensive for the inspected producers. The operation library registers invocation and cancellation, their backoffs and three timeouts. Callback backoff is also accepted. Recheck these guards when adding producers or reading state from another version.

## Scope

Use the manual history-nexus-cross workflow against disposable Actions databases. The nexus_cross_namespace scenario retains the nexus_cancel_swap replay, Describe, long-poll and cold Go readback checks. A separate target SDK client serves start. Between start and cancellation, the test renames the endpoint, requires the same ID and an incremented version, then retries the stale update and requires FailedPrecondition. The target queue must receive cancellation with the new endpoint name, original token and control header. The workflow enables system.forceNexusEndpointRefreshOnRead only on the disposable runner to exclude cache propagation lag. The callback token must identify the source namespace, operation and run. SQL checks for a missing target copy and compares a separate same-namespace operation in the target before and after the swap.

The swap occurs after cancellation acknowledgment. It tests replay on the successor. It does not demonstrate recovery of an unacknowledged request. The test uses Go peers and local active namespaces. It does not exercise remote forwarding, custom authorization, default cache propagation, HTTP middleware or external URLs.

## Evidence from 2026-12-29

[Actions 52555487412](https://github.com/auenkr/temporal-rs/actions/runs/52555487412) passed at bf67ee912, job 162608673568, artifact 18160476606. Go submodule 6f1263af4e13f70502187053004d4680d582e043. The only change from that tested tree before this note was restoring manual dispatch.

Go → Go, Rust → Go, Rust → Rust and Go → Rust each changed History PID. Every pair logged target start and cancellation, updated name, source completion, zero target rows for the source operation and unchanged SQL for the unrelated target operation. Each recorded one acknowledged cancellation attempt, database versions 3 → 5 → 6 → 7 and transitions 2 → 4 → 5 → 6. The three-second idle poll found no replay delivery. Each terminal result matched cold Go. The Go report covers one pair and the Rust report covers three, so their aggregate times do not measure relative performance.

Run 52551545821 was canceled while queued. Run 52552403996 hit a Go fixture variable collision. Run 52553791026 built both servers and saw the expected stale version rejection, but the fixture used raw gRPC status on an SDK error. The final run uses serviceerror.ToStatus and still requires FailedPrecondition.

Clean picks on 4c4ff3482 in order are afd319d41, f61c0fca1, d796f5cba, efdf3291d and b53b95902. Skip all temporary trigger and restoration commits.
