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
is unchanged. If later merging `550cdf740`, retain its
pre-expiry budget path and pass nil for the new final parameter on both
backoff calls. Keep `555b80da9` cancellation separate from exhaustion.

## Reconciled candidate

Manual Actions runs on `ad3e6517009e708669764540754e230eb098ebf7` atop
`666fac346`: `52189778662` (both replacements during backoff) and
`52189780954` (return after pickup). Each matrix covers Heartbeat and
StartToClose from both initial owners. Reported results for this revision:

- Backoff `52189778662`: 4/4 passed (`161386515072`, `161386515376`,
  `161386515387`, `161386515512`). Both replacements preserved the original
  deadline, CHASM rows and checkpoint before retry pickup in all four cases.
- Return after pickup `52189780954`: 4/4 passed (`161386521074`,
  `161386521452`, `161386521562`, and Go → Rust → Go StartToClose
  `161386521495`). The returning owner saw attempt two running with the
  original checkpoint and rejected the first token before expiry.

All eight cases passed on the reconciled revision, including terminal
exhaustion, stale completion rejection and the five-second duplicate poll.
The twenty-case suite was not repeated. For M2 take `ad3e65170` once and
the final version of this note; intermediate status commits are unnecessary.

On `wip/m2-seven-routes`, `ef32f300d` and `a60988356` already provide
both scenarios. The manual callers match `ad3e65170`. Both backoff hops
use the newer owner helper with a nil final argument. The eight results
above apply to `ad3e65170` only.
