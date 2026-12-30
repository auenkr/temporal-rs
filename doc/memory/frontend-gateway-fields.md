# Repeated and nested public HTTP query fields

Use the paired frontend_gateway scenario with separate disposable Actions
databases and pinned Go first. Keep its gateway-go.json for comparison.
The probe uses DescribeTaskQueue in temporal-system with Go Matching and
History. Worker is stopped before the HTTP requests.

## Binding behavior

The [generated Go handler](https://github.com/temporalio/api-go/blob/870a9983c75f/workflowservice/v1/service.pb.gw.go)
filters namespace and task_queue.name because they come from the route.
The [pinned query parser](https://github.com/grpc-ecosystem/grpc-gateway/blob/v2.30.0/runtime/query.go)
normalizes complete field paths before applying that filter. Thus repeated
taskQueue.name values are ignored while taskQueue.kind is still validated.
The Rust gateway derives the filter from the matched binding. Path decoding,
JSON bodies, host checks, authentication and quotas are unchanged.

Unknown children are ignored. Descent into a scalar or list is invalid
and the error retains the input spelling of the offending component.
A trailing bracket expression contributes its contents before that key's
values. This matters even on repeated enums and strings. No map conversion
or ordering across distinct query keys is established here.

## Controls

The 16 HTTP probes check path-bound duplicates, sibling validation, unknown
children, duplicate singular children, invalid descent, repeated enum order,
brackets and the existing reachability limit. With reportTaskReachability
enabled, five build IDs are allowed. A sixth occurrence, even a duplicate,
must trigger the handler's limit of five. Mixing versions.build_ids and
versions.buildIds checks the total count only. Go iterates distinct keys
in unspecified order. The Rust binding test checks both compiled route
aliases and verifies same-key order and duplicate preservation directly.

## Evidence

[Actions 52619292329](https://github.com/auenkr/temporal-rs/actions/runs/52619292329)
at 4f6f0a23c passed the paired comparison, both compiled route aliases,
the prior gateway checks and formatting. [Artifact 18185463893](https://github.com/auenkr/temporal-rs/actions/runs/52619292329/artifacts/18185463893)
contains the reports, traces and Go snapshot.

Restoring only http_api.rs from 0453818fb reproduced HTTP 400 on duplicate
taskQueue.name and HTTP 200 on taskQueueTypes[99]=1. Go and fixed Rust
returned 200 and 400 respectively. Descent into versions.buildIds now
reports the exact invalid path error. All three arms retained the five
versus six build ID boundary for ordinary repeated keys.

Pick e889091b4 above the timestamp work. The isolated workflow was removed
after dispatch.
