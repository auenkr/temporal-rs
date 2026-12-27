# Deterministic withdrawal at the heartbeat dispatch boundary

Prepared on deacedc6, separate from live reload 52075567681. No run requested.
The manual heartbeat caller's `heartbeat_recheck` boolean defaults off. Keep
the production sender untouched. The normal 13 controls run first.

The existing Go namespace property callback and Rust `Property::value` are
the injection points. No observer spans token construction in the original
sender. In the disposable Actions checkout only, the script extends the Go
build overlay and instruments the Rust property lookup before compilation.
Only `whn-recheck` and only the rollout key return 100 on first lookup, then
0. Other settings and namespaces delegate unchanged. This scripts config reads,
not the sender decision, and does not depend on file polling or scheduling.

The first signal targets an already started capable task with a waiting control
poll. Require History stderr to show exactly 100 then 0 before issuing another
signal. The normal suppression assertions require no Matching sends, no durable
outbound row, two persisted signals and linked close. A read mismatch reports
the observed sends before failing. Both owners must emit both new markers.

Prediction, not evidence: Go checks before Build and again synchronously at Send;
Rust on this base reads once. A single read with one Matching send identifies
the missed veto, whereas zero reads indicates a fixture or eligibility issue.
This does not measure refresh probability, test Update preparation or check
timeout changes after spawn. Ordinary file reload has a separate fixture.
When combining with the reload branch, reconcile the caller inputs and run
these probes separately: reload changes the namespace constraints and the
two probes have different timing budgets.

## Confirmed baseline and isolated fix

Coordinator confirmed Actions 52076051319 job 161021586884 at a764d7a7:
Go History passed. Rust failed before the second signal with reads=[100]
and sends=1 instead of [100 0] and zero sends. This confirms a missing
dispatch veto, not a file refresh failure.

Recheck the same namespace/workflow rollout after constructing a valid
notification and before scheduling any dispatch. Clone the timeout property,
not its value: resolve it inside the detached task immediately before setting
the RPC deadline and local timeout. Go does this inside Send's goroutine.
The unchanged paired fixture tests the veto and existing timeout controls,
not a deterministic timeout configuration change between spawn and poll.
Keep the sender pick separate from the branch-only trigger. When combining
with the metrics sender, put the veto before inflight and result accounting
for dispatch; preserve the pre-build eligibility and capability checks.
