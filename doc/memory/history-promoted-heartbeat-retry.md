# Retry after promoted standalone heartbeat expiry

Base `b8635e2f4` covered one-attempt expiry only. The standalone retry
fixture covered worker failure, not promoted timeout. Run
`history-promoted-heartbeat-retry.yml` for warm, cross-binary and original
one-attempt swap controls. Only standby History changes; Go pin
`6f1263af4e13f70502187053004d4680d582e043`, disposable PostgreSQL.

Baseline `52150334966`: Rust skipped the passive pure timer for maximum
attempts two. Go scheduled attempt two; the retry failure is exactly
`activity Heartbeat timeout` with Heartbeat type and **no** details in the
failure. The latest heartbeat stays separately on the activity and poll.
Terminal timeout instead embeds details. Rust now materializes the passive
heartbeat timer and uses the existing retry policy and stamped dispatch.

`52152791061` passed both warm legs and Rust→Go. Go→Rust persisted stamp 2
but Matching dropped pickup with `missing activity node` at 18:41:07 UTC
(artifact inspection `52154549374`). The final poll's short-context error
was secondary. Go stores empty `RequestData` as Proto3 with SQL NULL;
Rust stores zero bytes. For an existing data node only, Rust now decodes
the absent body as default request data. No extended poll or write retry.

`52154717255` passed at `ca6361d5e`, including formatting. Times UTC on
2026-12-27. Each replacement carried the exact second checkpoint.

| Standby | Job | Dispatch due | Started |
|---|---|---|---|
| Go | 161273609943 | 18:54:57.554791896 | 18:54:57.558850118 |
| Rust | 161273609744 | 18:54:18.710500633 | 18:54:18.722209010 |
| Rust→Go | 161273609982 | 18:55:22.320735609 | 18:55:22.323840091 |
| Go→Rust | 161273610100 | 18:59:01.595441431 | 18:59:01.606791987 |

Swaps preserve both renewals and three physical timer rows. Superseded
deadlines did not replace attempt one. Final expiry produced count/stamp 2,
started stamp 1 during ten-second backoff, then started stamp 2 at pickup.
The same run completed with the exact result, unchanged ordered CHASM rows
and no additional worker token over 12 seconds. Original one-attempt swaps
passed jobs 161273609994 and 161273610014. This measures worker-visible
delivery, not internal enqueue count, further expiry, reverse replication,
local retryable starts, or duplicate absence beyond the observation window.
