# Matching dispatch and queue updates

Actions Evals 51936169243 passed on `e06bd9311732790b6845de45e8031b0dc052fae8`
(`wip/m11-matching-dispatch`, M5 trace base `b9448575`). Dispatch `evals.yml`
with `scenario=matching_dispatch`, `matching_trace=true`, `iterations=3`,
`matching=rust`, `frontend=go`, `history=go`, `worker=go`. The all-Go and
Matching-only swap use separate disposable PostgreSQL databases and the same
pinned Go peers. No production changes were needed.

Each side completed 432 distinct first-attempt activities across six queues.
One partition, fairness on, 72 stored activities per queue before four pollers
start. The SQL count is a readiness barrier, not an ack or storage comparison.

- Queue API 8 RPS overrode worker 1 RPS. With 3:1 weights the first 36
  responses always split 27:9. First-to-last span was 7.874–7.882 s Go and
  7.875–7.878 s Rust. The trailing light-only drain is expected after the
  heavy key empties; the starvation check only covers the competitive prefix.
- Queue API 100 RPS with default 3 RPS per key and equal weights gave 18:18
  in every prefix and about 10.67 s overall on both sides. The test checks
  each key's span independently. Response order can vary across pollers.
- `UpdateTaskQueueConfig` returned the requested limits and queue reason and
  identity. Direct deprecated `UpdateFairnessState(V0)` returned an empty
  response, preserved the described config and did not disable fair dispatch.
  This matches the pinned Go handler's no-op contract, not a migration RPC.
- The `matching-trace` artifact contains both calls.tsv files and the paired
  report. Both update methods had 6 calls per side with matching OK statuses
  (frontend and evals respectively). Nine of 44 methods were observed with
  identical caller/window/status sets. Counts can include retries/background
  traffic; activity polls were 470 vs 472, not the delivery count.

This is bounded backlog evidence, not a guarantee under continuous arrivals,
multiple partitions, failover, live rate changes or other persistence engines.
