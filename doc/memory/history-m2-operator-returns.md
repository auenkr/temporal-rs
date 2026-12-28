# Standalone operator returns on the M2 round-trip base

Base `ad3e6517009e708669764540754e230eb098ebf7` atop `666fac346`. Apply in order:

1. `1ff95e68a`: manual cancellation return, replacing `77427860b` and its note.
2. `98d157ec0`: Rust-only scheduled retry pause/resume and focused test from
   `8bd44433b` plus `3665c9639`. Skip if equivalent support already exists.
3. `2ce8d34f5`: manual pause return including the prerequisite pause fixture,
   operator config scoped to pause, and shared stamp helper adaptation.
   Do not also take the original pause workflow or `082d2fce8`.

`retryStamp` requires count two and the exact dispatch time. Expected
stamp/started pairs: scheduled and canceled 2/1, paused 3/1, ordinary pickup
and started timeout return 2/2, resumed pickup and exhaustion 4/4. The two
return modes alone use 80s failure backoff. Each selects four jobs; default
cancel/exhaust and timeout axes, markers and both timeout callers remain intact.

Source evidence only: `52192623064` cancellation and `52194844644` pause each
passed four jobs. `52189778662` and `52189780954` passed on the base. No
combined verification was dispatched; these are not results for the new tree.
