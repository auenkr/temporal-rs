# Shortened ScheduleToClose during admitted backoff

`t3/history-activity-shortened-expiry` extends `4e05b97f` without changing
production. Keep the 14-record expiration and 16-record duration pairs. A
third isolated pair, `history_activity_shortened`, requires ten ordered reads
per implementation and uses the same pinned build and Go peers.

1. Schedule two activities with 420s total budgets and 240s retry delay. While
   running, update only ScheduleToClose to 30s and 90s respectively. The
   20s ScheduleToStart and 25s StartToClose fit both updated budgets.
2. **Admission:** fail attempt 1 explicitly. Require a persisted, unstarted
   attempt 2 with the original failure. Its scheduled time must fall after the
   shortened deadline but before the unchanged original retry expiration.
   Never poll attempt 2. These are six reads: before, updated and admitted
   for each workflow.
3. **Delivery:** require the 30s timeout on the original owner. Swap History
   to Go, verify the 90s case is still pending with identical retry schedule,
   reread the 30s timeout unchanged and require Go to deliver the 90s timeout.
   These are the other four reads. Verify seven history events, original
   schedule attributes, no second start, exact ScheduleToClose timeout with
   retained worker cause, activity removal and one scheduled workflow task.

Compare event time against the first schedule plus updated duration, allowing
1ms for timer precision and 15s for processing. The timeout must precede the
admitted retry. This is a fixture timing bound, not a service guarantee.
CI deferred pending parent `52070429641`. No pass claimed. Reconcile parent
findings before releasing one combined job on this branch only.
