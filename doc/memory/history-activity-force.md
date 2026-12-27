# Activity validation order and forced completion before poll

Comparison-only branch based on `03f2c4a01259c036b22397209cc8419968fb497f`.
No Rust changes in this probe. `history-activity-force.yml` calls the paired
runner once for `history_activity_force`: fresh PostgreSQL databases, pinned
all-Go baseline then Rust History with the same Go peers. Inspect the
`activity-force` lines and full status differences in the scenario error.
The probe accumulates validation failures so one error cannot hide a second.

Go `updateactivityoptions/api.go` rejects restore plus a nonempty mask first,
then missing options on the non-restore path. An explicit ID is collected
before mask validation but resolved afterwards. With options and no mask,
an unknown ID therefore yields InvalidArgument, whereas a type matching no
activities yields NotFound. A valid mask plus an unknown ID yields NotFound.

No activity poll is issued. Heartbeat, cancellation and a scheduled-token
completion should fail with ErrActivityTaskNotFound. Verify the scheduled
row still has attempt one, no start and its original timeout. Only completion
by ID may synthesize a start. The run ID is omitted, as supported by Go's
`SetActivityTaskRunID`. Assert start identity, empty request ID, attempt,
event links, result, follow-up workflow task and removal of the activity.
Replay with a different result before and after Go takeover must not overwrite
the original. A rejected force call skips the dependent success checks.

Require a passing Go leg and the candidate's exact failures before fixing.
Source hypotheses: early selection may return NotFound for an explicit
unknown ID without a mask; shared attempt validation may reject an unstarted
by-ID completion. These are not recorded as observed CI outcomes. No fixture
corrupts cached events or persistence to manufacture a missing scheduled event.
