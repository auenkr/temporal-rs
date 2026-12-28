# Standalone pause across two replacements

`52127864291` already exercised one replacement while paused. This isolated
extension of `9cf8e4f42` runs only the four pause-return combinations. Pause
attempt two in failure backoff, replace History twice before the 80s deadline,
then poll through original due +7s (duplicate timer at +2s). Require paused
state and persisted 2/3/1 stamps across both replacements. Resume only after
the quiet window; replay both operator IDs and require one attempt two with
dispatch inside the resume RPC and stamps 2/4/4. Keep stale token, exhaustion,
terminal row and five-second duplicate-poll gates. This is bounded observation,
not physical timer removal.

Actions `52194844644` passed 4/4 at `082d2fce8eb4c1b259b8400d804909925bd19a24`
with Go peers pinned to `6f1263af4e13f70502187053004d4680d582e043`. Jobs
`161402778706`, `161402779080`, `161402779125`, `161402779214` covered
Go → Go → Go, Rust → Rust → Rust and both mixed return paths. All four
observed no early delivery and one resumed attempt after eligibility.

M2: use `082d2fce8` after the pause support and fixture from `9cf8e4f42`
or equivalent, not as a standalone production fix. Keep the caller manual
and operator commands enabled only for pause. Merge the pause-only axis
without replacing the default cancel/exhaust or timeout gates. If adopting
the expanded `retryStamp` helper, pass `(2, 2)` for the started timeout
return in `ad3e65170` and `(2, 1)` for scheduled cancellation. This run
verified the isolated pause base, not the combined M2 tree.
