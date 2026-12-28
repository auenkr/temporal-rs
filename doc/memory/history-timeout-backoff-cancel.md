# Standalone cancellation after timeout backoff takeover

`52123306721` canceled failure-driven retries. `52123297999` let timeout
retries run to exhaustion. Neither canceled a scheduled timeout retry. This
isolated comparison uses `d008686d6` with the Rust-only dependency from
`072527c07` (`cbb714a9`, do not pick twice). No replication or reset.

Require real Heartbeat or StartToClose timeout, persisted attempt/stamp/started
2/2/1, unchanged rows, checkpoint and due time through each History swap.
Cancel on the receiver before due. Check close time and outcome across replay,
retained timeout, requester and encoded reason. Compare CHASM rows only after
replay, reject the original completion and poll through due +7s. This is not
physical queue deletion or a concurrent pickup race.

Actions `52178369790` passed 4/4 at `555b80da9f9225a87feb431e79e77cd86b0785f0`
with pinned Go `6f1263af4e13f70502187053004d4680d582e043` and Go peers.

| History takeover | Heartbeat job | StartToClose job |
| --- | --- | --- |
| Go → Rust | `161349699248` | `161349699201` |
| Rust → Go | `161349698966` | `161349699271` |

Each job required exactly one takeover marker and one cancellation marker,
with no exhaustion or budget marker. All four rejected stale completion with
NotFound and observed no delivery through due +7s. No new Rust fix was needed.

M2 exposes the four cases through manual dispatch of
`history-timeout-cancel.yml`. The failure restart and outcome axes remain
neutral. Require one takeover marker, one cancellation marker and no
exhaustion or budget marker. These cases are separate from the twenty-job
retry comparison and its failure-driven cancellation checks.
