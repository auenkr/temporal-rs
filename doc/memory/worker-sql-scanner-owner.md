# SQL scanner identity during per-host Worker startup

[Run 52571834121](https://github.com/auenkr/temporal-rs/actions/runs/52571834121/job/162665665233)
passed on ce03ecdc0 over 3eb0492f0. The retained scanner-registration
workflow is manual only.

Pinned Go 6f1263af4 uses two identity providers. In service/worker/service.go
the service gets HostInfo from the membership provider and passes it to
initScanner. Scanner.Start uses temporal-system@ plus that identity for SDK
workers. The hostname provider in fx.go supplies workerManager. Rust had
kept the namespace manager identity on both SQL scanner queues even in
per-host mode. Global::options now uses the advertised Worker address there,
as parent-close already does. The existing ring placement and cron client
identity remain unchanged.

The Go overlay required the exact SDK worker identity for HistoryScannerSQL,
TaskQueueScannerSQL and AllScannersSQL using a supplied 127.0.0.1:7239
membership address. All three passed. Rust passed 23 global tests with three
ignored, four SQL scanner guard tests and targeted formatting.

The live Rust CLI used pinned Go peers and disposable PostgreSQL. The disabled
control had no scanner pollers or cron. The ring control retained its scoped
PID and namespace. In history-host both scanner queues had workflow and
activity pollers identified as temporal-system@127.0.0.1:7239, while the
default workflow poller used the hostname. Both cron starts retained the
scoped requester. History cron run 01a2c2d3-432e-7187-b040-42b065c8b056
was requested by PID 38401.

Both cross-queue histories recorded the membership identity for workflow
completion and activity start on attempt one. Go and Rust replay passed.
The empty History scan left the seeded tasks intact. The task queue scan
removed the expired queue and three tasks, retaining the live task at range
7. Stock scanner queues and the scoped executions queue stayed unpolled.

This covers one live Rust process and a mocked Go registration contract.
It does not establish multi-host placement or Go cron client identity.
No stock activation, retention verification, restore or NoSQL changes.
