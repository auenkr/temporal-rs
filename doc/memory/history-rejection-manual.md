# M2: manual rejection swap producer

The remote default branch was `main` at `b11f702fd` during this audit. It
lacked `history-rejection-swap.yml`. The published fixture variants at
`97240f407` and `bad959ee2` were push-only. No alternate published manual
route with the required caller path was found. This patch prepares a route;
it is not live on that default branch and no producer was dispatched.

After the corrected swap fixture, pick `856941d3e` only if the caller still
lacks `workflow_dispatch`. The one-line addition keeps the existing branch
and path filters, fixed `history_rejection_swap` scenario, read-only contents
permission and local `history-delete.yml` job. No revision override, alternate
caller, artifact rename or gate changes. A different top-level caller would
not satisfy the portable replay workflow-path check.

For a future consolidated comparison:

1. Check the default branch exposes the manual workflow and the target ref
   contains the same caller, corrected fixture and gates. Check for existing
   successful or running swap jobs on the exact candidate SHA before launch.
2. If needed, select **History rejection contracts across owner replacement**
   on the candidate branch or tag, with no inputs. Do not dispatch the generic
   deletion workflow. Verify the resulting run head, not just the ref name.
3. Require success, path `.github/workflows/history-rejection-swap.yml` and
   unexpired `history_rejection_swap` containing `go.trace` and `rust.trace`.
   Use its run and artifact IDs with a strict report produced and tested on
   the same SHA. The historical pair is not a substitute for this comparison.
