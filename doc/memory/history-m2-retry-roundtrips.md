# Double replacement on M2 retry-twenty

Source comparison against `666fac346a32952c7aa26e4553443c2d8d32107a`:
the three retry Go fixtures and twenty-case caller match `334345158`.
The shared workflow differed only in its push branch list. Keep M2's list,
newer Rust validity logic and existing dispatch, cancellation and timeout
support. No Rust, selector, budget, or failure fixture pick is required here.

Apply this consolidated delta **instead of** `cfa78cf45` and `839121a6b`
and their evidence commits. Both new callers are manual-only. Default inputs
remain false: ordinary takeover still requires one exact marker. Double
backoff requires both directions before due; started return requires one
backoff and one live-return marker. Both retain exhaustion and stale gates.

`52185486902` and `52187515014` each passed four isolated jobs on the source
branches. Neither is an integrated M2 run; the original twenty-case caller
is unchanged. No CI requested. If later merging `550cdf740`, retain its
pre-expiry budget path and pass nil for the new final parameter on both
backoff calls. Keep `555b80da9` cancellation separate from exhaustion.
