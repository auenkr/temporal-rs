# M2: rejection controls on P0 HANDOFF and PEERS

Source reconciliation only, no new CI. Reference `84abe090c` is M6's inline
identity patch over the `8633f1d2a` reconstruction (retry-twenty plus eager,
HANDOFF `b308423c2` and stream `9566494f4`). Do not merge the reconstruction.

- If neither rejection fixture nor its notes are present, cherry-pick only
  `bad959ee25f2a94f7ae9c2605923e887c0192d59` for the complete evaluation.
  If already at `3b2a2da54`, take `97240f407`, `7182decea`, `f1efdfdfd`
  instead. At `f1efdfdfd` or equivalent take no fixture pick. Do not stack
  the squash with its components. The setup correction is mandatory.
- The existing patches applied cleanly. The scenario, both wrappers and
  three prior notes match `f1efdfdfd`. In `main.go` only the two exact
  `history_rejection_effects` and `history_rejection_swap` selectors and
  their `nexus-direct.yaml` override are added. In `history-delete.yml` the
  conditional marker step precedes the existing eager takeover step. Keep
  both. The two wrappers have branch-specific push filters, not P0 triggers.
- No `evals.yml`, HANDOFF recorder, child race, peer tracing, inline identity,
  production matrix or strict checker edits. The shared `pollWorkflow` and
  `isFirstDelivery` helpers retain their contracts despite unrelated changes
  to `transfer_dispatch.go`. Do not feed standalone traces to the strict join.

`history-baseline.py` requires the two missing-target errors and synchronous
NOT_IMPLEMENTED for `CancelNexusOperation`, and three matched Unknown results
for `InvokeStateMachineMethod`. Both classify as `exact-rejections-only` in
default HANDOFF. `history-rpc-evidence.py` labels paired errors without OK
or unmatched rows `rejection-only`. Neither CHASM request cancellation nor
successful Nexus start counts as an OK for either method. Preserve those
rules rather than hard-coding counts. Strict `52189118720` at `04467fbd5`
remains 70 successes, two rejection-only, seven unobserved. Swap `52195104232`
at `7182decea` is supplemental negative evidence, not a P0 execution.
