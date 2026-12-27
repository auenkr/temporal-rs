# Native stream evidence for the common History candidate

## Preparation, not a new pass

`d8558c22893520e22583e1f419bf2b47f7d91756` has the native Go/sender matrix
and the same `native_stream.go` and `replication_poll_live.go` as the parent
of `7dd7fc3ffec38d3587bbb6afcfb78bda771610d9`. It lacks that commit's live
listener proof, trace uploads and pair verifier. The existing trigger for
the isolated branch is not a common-candidate trigger. Prior run `52172433551`
demonstrates the fixture only; its results cannot be credited to another SHA.

M6 selects the suite and owns dispatch. Include the four-file evidence delta
from `7dd7fc3ff` once, or use its equivalent already present on the candidate.
Use the existing reusable `namespace-smoke.yml` with `global_restore=true`,
`history_case=native_stream`, `fixture=native-stream-evidence`. No receiver
swap, crash overlay, delayed failover, relay or unrelated History isolation
flags. The caller needs `actions: read` and `contents: read`. If the wrapper
is not on the default branch, use the common workflow's own trigger. Do not
dispatch namespace smoke again if both lanes are already scheduled.

## Acceptance gates

- Compare the run's exact head SHA with the common candidate. Both captures
  and the pair verifier must share SHA, run ID, attempt and Go checkout
  `6f1263af4e13f70502187053004d4680d582e043`. Do not pair a partial rerun
  with a previous attempt. Download `stream-evidence-native-go` and
  `stream-evidence-native-sender` into separate artifact-named directories
  under `captures` in the same run; invoke `native-stream.py pair` there
  from the repository root. Retain `stream-evidence.json` separately.
- Check live executable, service arguments and listener ownership via
  `/proc`. Active 7234 must be unchanged before direct reads and after
  delivery. Go control combines worker, matching and history; Rust runs
  History alone. Restarted standby 8234 is Go in both lanes.
- Direct History `StreamWorkflowReplicationMessages` must return a nonempty
  task from the expected peer with the exact namespace/workflow/run. Cancel
  without ACK, close shard 1 and require protobuf-equal replay, not just
  stream establishment. Both exclusive frame bounds must exceed task ID.
- Read PostgreSQL `global_active.shards` queue 3, reader `8589934593`, one
  scope. Range ID must increase and next must stay positive, unchanged and
  at or below task ID until replay. After native delivery next must exceed
  task ID. With redirection disabled both local histories must match exactly
  at two events. Compare deterministic digests within each lane, never
  across independently generated workflows.

This is supplemental bidirectional stream evidence, not a unary outcome,
receiver crash test or wire ACK latency measurement. Keep the strict
`history-rpc-evidence.py` inventory and frozen refs unchanged.
