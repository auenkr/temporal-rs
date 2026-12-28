# Optional M2 swap verification ref

Remote inspection found `main` at `b11f702fd` without the swap wrapper.
The sole configured push branch `t3/history-rejection-swap` already points
to `f1efdfdfd`; do not move that evidence ref. The manual option is not live
on the default branch. No existing fresh-ref route was found.

If needed, include `1c1efe25f` on the corrected swap wrapper **before**
freezing the common candidate. It adds only the literal push tag
`refs/tags/verify/m2-history-rejection-p0` (unused at audit time). It does
not depend on manual dispatch. Branch paths remain unchanged; tag pushes
do not use the path filter. There is no wildcard or new caller. Skip this
pick if a suitable route already exists.

For M2 only, when authorized to run producers:

1. Check the exact tag remains absent, no matching job is active or green,
   and no other workflow on the chosen candidate would publish or deploy on
   this tag. Check tag rules and Actions permissions. The candidate must
   contain the trigger and must not have a CI-skip directive. The preparation
   commits here deliberately skip CI; do not tag this preparation branch.
2. Use a fresh lightweight tag at the exact consolidated commit, without a
   follow-up trigger commit. Never move or reuse a published tag. If the
   strict result already targets a SHA without this trigger, adding the line
   creates a different revision and cannot complete that historical pair.
3. Check the successful run path is `.github/workflows/history-rejection-swap.yml`,
   its head is the consolidated SHA and the unexpired `history_rejection_swap`
   artifact belongs to it. Supply that pair and the same-SHA strict pair to
   the unchanged portable replay. This option enables only the swap producer;
   it does not launch the strict checker or relax its provenance requirements.

Source audit only. No tag created, producer run, or default-branch change.
