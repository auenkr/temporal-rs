# Retention isolation during injected Worker startup

Select server=true in worker-history-retention-live.yml. This implies
persisted age and live polling on disposable Actions PostgreSQL. A test-only
Services provider invokes build_with_retention through startup::run_until.
The Worker uses the server's actual registry, History client, SQL inventory
and queue registration. The Admin wrapper counts every attempt and forwards
only the first exact seed request to loopback Frontend. Shutdown requires
one attempt and one warning-free response. No stock or restore selector changed.

[Run 52607748246](https://github.com/auenkr/temporal-rs/actions/runs/52607748246)
failed before startup because Go tests run from the package directory.
Resolve the Worker settings beside the absolute cluster config. The scan
deadline remains 40 seconds.

[Run 52609414929](https://github.com/auenkr/temporal-rs/actions/runs/52609414929/job/162795481711)
passed at 842c00109 with Go peers pinned to 6f1263af4e13f70502187053004d4680d582e043.
Both SQL and scope guard tests passed. Two fresh namespaces had the same
workflow ID, independent terminated runs aged 27 hours in SQL, 24-hour
retention, a two-hour buffer and separate running successors.

* Worker PID 19640 owned port 7249. Both scans recorded workflow and
  first-attempt activity owner temporal-system@127.0.0.1:7249. The automatic
  scanner cron run was 01a2c390-4ab3-7332-990f-c790706c72ee on both reads.
* Scan 01a2c390-49aa-783d-aca7-f0e5878a94a9 deleted the selected execution
  01a2c390-48ab-7508-8c70-351f6ee8e437. Scan 01a2c390-4b5a-7e1a-9bd0-af7ff7b4737a
  cleaned its old inventory branch after History returned missing state.
* Each scan required three successes, one error for the out-of-scope
  completed execution and one skip for the 47-hour branch. The independent
  run 01a2c390-4935-77b9-ae5b-34d4257f5c30 retained its original mutable
  state, execution, history, visibility and inventory. Both successors
  and the recent closed run were unchanged.

The fixture submits two immediate workflows on the registered scanner queue.
It does not wait for cron expiry. The original three-pass poller mode retains
the missing-registry control. This run covers injected server lifecycle with
Go peers only. It does not authorize scanning arbitrary inventories or enable
retention through the stock CLI.
