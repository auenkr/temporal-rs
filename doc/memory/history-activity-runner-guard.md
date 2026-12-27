# Activity mode guard

At `1861715e3`, an unsupported `expiration` argument silently selected the 28-record default. Bring in the expiration fixture and selector from `4c8618e5` first. Then apply runner-only `83e2cdee`: no argument still selects 28 records; explicit empty, unknown or extra arguments return 2 before output or database setup. All six named modes retain their own config and record counts.

Port only the negative step and expiration run block from the candidate workflow into M2, not the branch filter or job replacement. The invalid config sentinel is scoped to the negative step so fallback would fail with status 1, not the expected 2. The positive pair requires 14 records per side: three pending and eleven terminal. Candidate not executed; original expiration pass 52070429641 predates this guard.
