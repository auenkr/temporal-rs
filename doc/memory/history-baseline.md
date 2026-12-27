# History service baseline at b11f702fd

Use Actions `evals.yml` on `wip/m2-history-baseline` with `scenario=history_handoff`, `iterations=1`, `frontend=go`, `history=rust`, `matching=go`, `worker=go`. Explicit selections matter because automatic selection runs the broader matrix. Each side uses a fresh PostgreSQL schema and the same pinned Go submodule `6f1263af4e13f70502187053004d4680d582e043`. The `evals` artifact contains `history-baseline/{go,rust}/target.json`, `calls.jsonl` per side and `history-baseline/inventory.tsv`.

The initial trace window ends before the first process swap. It verifies the four executable paths, service arguments and PIDs, History's socket inode on port 7234, and each direct RPC peer. The last JSONL row records the run, shard, persisted range transition and next event ID. `CloseShard` forces reacquisition. The same run must retain the full ordered CHASM rows, five ordered events and SDK result. Subsequent existing handoffs exercise restarted owners, completion by the other language and rereads by the creator. These later RPCs and indirect calls through Go peers are outside the direct inventory.

The pinned service has 78 unary methods and one bidirectional replication stream. Count explicit methods and `workflow_methods!` entries in the HistoryHandler implementation separately from generated defaults. An override can still return Unimplemented on unsupported inputs. Compare unique status and message pairs, keeping individual calls for page counts and rechecks. A matching error is evidence for that input only. Unobserved methods have no direct acceptance claim.

## Proposed order after clearance

1. Refresh `wip/m2-gs-child` ea8fa5b2 against the accepted base. This already combines repaired M6 History via d8e46635, the 6c56173c shard fixture and ae7c2289 child work. Exercise plain_close_gap and reset_replay separately, delayed completions and markers, global restore, enabled and disabled child transfers, versioned dispatch and all three cron occurrences. Keep M3 scoped restore 6c57dc23d separate despite shared ancestry.
2. Verify `worker/m1-scheduler-public` ebc09ea22 from bf97edaa with scheduler ownership, duplicate patch and reconnect controls.
3. Reconcile `t3/codex-m9-archival-filters` aaf8f39fd including history and visibility archival. Exercise retry, cross-read and retention fencing.
4. Reconcile `t3/codex-m8-nexus-creation` 40e2ba060 including ea74ce2dc. Check durable start, duplicate, cancel and timeout handoffs. Review shared engine wiring with archival.
5. Verify `t3/codex-m10-workflow-updates` 3a95bff23 before the unverified terminal follow-up `t3/m10-terminal-update-callbacks` 8200de11f. Check callback_handoff, rejection after reset, early closure and duplicate delivery. Reconcile shared callback mutation and Nexus completion code with steps 2 and 4. The last three families share base 6fab8aeb.

Repeat isolated History comparison, History compatibility and full CI on each proposed combined head. The compatibility replay is a separate test of internal operations. It does not supply live RPC coverage.

## Observed results

Actions 52031235094, job 160877969836, artifact 17944614017 passed first attempt at `b1e9aa6db453f899d2245207575759c75ba871fc`. Go History PID 11254 held listener inode 41669 and Rust PID 12405 held inode 48767. Each retained its identity across the direct probes. Both reacquired shard 4 from range 1 to 2 with one unchanged CHASM root and next event 6. The subsequent ownership handoffs also passed.

Of 79 methods, 55 have overrides and 24 use defaults. Seven succeeded on both sides (`GetMutableState`, `PollMutableState`, `DescribeMutableState`, `DescribeHistoryHost`, `GetShard`, `CloseShard`, `GetWorkflowExecutionHistory`). `GetMutableState` also matched InvalidArgument with exact message `Namespace not set on request.`. `DeepHealthCheck` returned OK on Go and Unimplemented `Not yet implemented` on Rust. This is a recorded gap and the baseline expects it until the implementation changes. The other 71 methods (48 overrides and 23 defaults) were unobserved in the direct window. The report compares status code and message only for errors, without asserting rich status details.
