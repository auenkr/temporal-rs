# M2 SDK checkpoint controls

Candidate on `4b4264804` reuses the shared runner and matrix config after `reset_token`. Retention (`52075747348`) and clearing (`52076130929`) are independent pending Actions runs, not integrated evidence. No workflow trigger changes.

Both modes require a single Go takeover, separate databases, completed SDK worker shutdown, and a decoded `2:replacement` result. Retention expects four records including original progress inherited by the replacement. Clearing expects five: ResetActivity requests clearing while paused, rescheduling removes the original progress, and the replacement sees no heartbeat details. Neither unpause requests clearing. Keep the eight-record token replay and its three takeovers separate.
