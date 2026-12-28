# Standalone pause across two replacements

`52127864291` already exercised one replacement while paused. This isolated
extension of `9cf8e4f42` runs only the four pause-return combinations. Pause
attempt two in failure backoff, replace History twice before the 80s deadline,
then poll through original due +7s (duplicate timer at +2s). Require paused
state and persisted 2/3/1 stamps across both replacements. Resume only after
the quiet window; replay both operator IDs and require one attempt two with
dispatch inside the resume RPC and stamps 2/4/4. Keep stale token, exhaustion,
terminal row and five-second duplicate-poll gates. This is bounded observation,
not physical timer removal. Verification pending.
