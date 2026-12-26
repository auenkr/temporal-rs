# Two-Frontend quota comparison

Use `frontend-trace.yml` with `scenario=frontend_quota` and `strict=false` for the focused comparison. The two disposable clusters each have PostgreSQL, Go History, Matching and Worker. Frontend runs twice, both Go in the control and both Rust in the candidate. Use `config/frontend-quota-pair.yaml` only for this selector. The single-host quota and paced history fixtures retain their original settings.

The peer uses public gRPC 7333, HTTP 7343 and membership 7033 on loopback. Both Admin DescribeCluster responses must show two Frontend members before namespace creation and again after recovery. The peer process proof checks binary, command line and listener ownership. Keep `peer-proof.tsv` and `peer-calls.tsv` alongside the primary proof and calls. Peer calls are checked independently and do not inflate primary API coverage.

The shared namespace visibility limit is 2 requests/s with burst ratio 2. Both Frontends must admit two scans and reject the third in one 900 ms round. A fallback quota of 20 would admit all three. The service rate for namespace replication APIs is 1 request/s per host. Duplicate registrations reach AlreadyExists twice per host and then exhaust the service bucket. Repeat after 2.2 seconds with reversed host order. Avoid SDK retries during the bursts.

Global namespace concurrency is two. With SDK worker polling disabled, hold one real workflow task poll at each host and verify both identities through Matching. An extra poll on each host must fail immediately. Deliver distinct workflow tasks to release the held polls and verify new polls return the expected new run IDs. The fixture ends with disposable open workflows. Each host returns five ResourceExhausted responses. Check the message, typed failure, initial metadata and absence of cause/scope in trailers for RpsLimit/Namespace, RpsLimit/System and ConcurrentLimit/Namespace.

This tests stable membership and equal shares. It does not establish redistribution during failure, nonuniform traffic borrowing, internal worker quotas or downstream persistence exhaustion.

Actions 52012287698 passed the initial two-host comparison. Actions 52014093287 passed at `51925b8a6bd3b40958cdc5f8ca7d12cae6db76ac` with the dedicated config and one shared 900 ms deadline across both hosts per round. Both sides matched all ten rejections and recovered. No additional service fix was required after the initial-header change at `501883185`.
