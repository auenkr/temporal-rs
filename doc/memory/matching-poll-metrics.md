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

No scoped runtime discrepancy was found. This check does not compare
durations, bucket boundaries, cancellation or error labels, forwarded polls,
or OpenTelemetry export.
