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
physical queue deletion or a concurrent pickup race. Verification pending.
Keep the caller manual-only on integration; the push trigger is branch-only.
