# Standalone insufficient retry budget across History replacement

`52125827056` exercised same-owner budget exhaustion. `52123297999` swapped
after a retry had already been scheduled. Neither replaced History during
attempt one before a timeout that prevents retry. This fixture combines the
budget and takeover inputs on `7db68baa4`, without invoking either old matrix.

Give the replacement 40 seconds before Heartbeat or StartToClose, with 48s
schedule budget and 10s retry delay. Require both History binaries, active
attempt 1/1/1, unchanged CHASM rows and original timing/checkpoint before
expiry. Then retain the budget gates: original timeout as LastFailure,
ScheduleToClose as outcome, no retry schedule, stale completion NotFound,
no delivery through rejected due +5s and exact execution/CHASM columns.
Only the existing positive approximate size allowance applies. No replication,
unbounded non-delivery or production changes. Actions verification pending.
Drop the branch push trigger when integrating the manual caller.
