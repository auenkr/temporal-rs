# Public activity candidate, dispatch held

`t3/history-activity-public-integrated` combines the public Go baseline tip
`7b8283fe` with `3585ba47` (forced completion and option precedence) and
`3924fe26` (finalized scheduled-event cache). Integration merge
`c6b15708f27275a0dcf609bd939283e081bd43da` required no conflict resolution.
The two standalone tips remain unchanged. The engine directory matches
`3585ba47`; mutable-state transaction code matches `3924fe26` exactly.

Only by-ID completion permits an unstarted activity. Both start versions
nonzero still require equality; otherwise the legacy token version must be
zero or match. Scheduled tokens still require matching attempts. Heartbeat,
failure and cancellation still require an existing start. The cache refresh
changes neither token validation nor completion logic.

Public probe blobs match the baseline workflow pins:

- `history_activity_force_public.go`: `c5372e629cde16791eb68bb60e9d2330877f3280`
- `history_activity_public_failure.go`: `9e0fb7560ce8b438cc70c743bea6fb27ea8d56b6`

Direct force assertions are unchanged; the start comparison still requires
full scheduled-event equality and exact replay. Prior start job `160971478940`
failed in the Rust comparison step, not the baseline. Standalone reruns
`52064151940` (cache) and `52064385630` (force) were reported queued.

Go public control `52061721568` was last reported running. No paired run
requested here. The public workflow remains reusable-only; await the baseline
before adding a scoped caller. A public pass would not replace either direct
comparison, particularly the cache check that requires a real worker start.
