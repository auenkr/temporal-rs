# Matching poll metrics on live servers

[Focused Actions run 53025601498](https://github.com/auenkr/temporal-rs/actions/runs/53025601498)
passed at `90af4676395d4725d7f82e3de7a5e866dde6b734` against Go
`6f1263af4e13f70502187053004d4680d582e043`. Select `matching_polls` with
`matching_poll_metrics=true`, one iteration, auto service choices and tracing
off. Only Matching swaps to Rust. The evals artifact contains the four
`poll-metrics-{go,rust}-{0,1}.json` snapshots.

Use one partition and disable the server's per-namespace worker in this
fixture. A fresh namespace without an eval SDK worker alone still showed
[three requests for one completed poll](https://github.com/auenkr/temporal-rs/actions/runs/53023542674)
on Go. The interceptor counts requests at entry and observes latency at
return. Scheduler and batcher workers can hold other polls open in the same
namespace. Handler metrics have no queue label to filter them out.

For each of Workflow and Activity the direct empty poll returned OK with an
empty protobuf. The subsequent Frontend poll delivered the expected workflow
ID. Both servers exposed the following cumulative counts per type.

| Series | After empty | After delivery |
| --- | ---: | ---: |
| service_requests | 1 | 2 |
| service_latency and service_latency_nouserlatency, each | 1 | 2 |
| poll_timeouts and poll_latency with poll_result=timeout, each | 1 | 1 |
| poll_success and poll_latency with poll_result=dispatch, each | 0 | 1 |

No service_errors series appeared. Successful handler series carried
namespace, operation and service_name with no separate status code label.
Queue latency used forwarded=false and partition 0. The eval filters the
exact namespace before dropping its random name, compares all remaining
nonempty labels and requires histogram buckets and sample counts.
See pinned Go common/rpc/interceptor/telemetry.go and
service/matching/pri_matcher.go for request and poll outcome semantics.

## Invalid queues and forwarded dispatch

[Extended run 53027889848](https://github.com/auenkr/temporal-rs/actions/runs/53027889848)
passed at `bd22152adcb5f869ae65eb5afad624bfe7d958dd` with the same settings
and Go pin. Two more snapshots per server follow the original phases.

- Phase 2 sends a nonnumeric partition suffix to both poll methods. Both
  return gRPC InvalidArgument. Each operation reaches three service requests
  and three samples in each handler latency histogram, with one
  `service_error_with_type{error_type=serviceerror_InvalidArgument}` and no
  `service_errors`. Queue counters and histograms remain unchanged. See
  common/tqid/task_queue_id.go and common/rpc/interceptor/request_error_handler.go.
- Phase 3 explicitly polls child 1 while writes target root 0. Each operation
  reaches five requests and five samples in each handler histogram. Each
  child records one `poll_latency` with `forwarded=true` and
  `poll_result=dispatch`. Each root records one `forwarded_per_tl`, one
  `local_to_remote_matches` and a second `poll_success`. The root does not
  duplicate the child poll latency. Both polls contribute to a single
  namespace-scoped `forwarded` series with `operation=AddWorkflowTask` and
  `service_role=matching`, as in service/matching/handler.go.

No scoped runtime discrepancy was found. Both partitions share one Matching
process. Cross-host forwarding, cancellation, unexpected failures, durations,
bucket boundaries and OpenTelemetry export remain outside this check.
