# Direct workflow Nexus completion replay

Audit `af0c30bb` had no rows in its selected artifacts, not an absence of
implementations. Existing `nexus_completion` and `nexus_chasm` call both
History RPCs directly. Earlier evidence in `chasm.md` includes `51660537374`
and `51667335762`. This branch reuses those fixtures at `68ee3ba3`, Go
`6f1263af4e13f70502187053004d4680d582e043`. No sync, delivery, standalone
root, HTTP routing or production changes.

The old fixtures rejected a duplicate before Go takeover and inspected history
afterwards. With `EVALS_NEXUS_REPLAY=true` capture the three accepted requests
in memory, including original timestamps. Require identical immediate retries,
then replay them over a fresh connection on Go and compare NotFound messages
within the same workflow. Never log callback tokens. Existing event checks run
after that replay: one start and one terminal outcome, fabricated early success
with payload and link, ordinary failure and cancellation with preserved cause.
CHASM missing outcome is Unimplemented; HSM malformed failure is InvalidArgument.
Both require NotFound for missing/wrong request IDs. Neither RPC is generally
unsupported. This checks duplicate callbacks, not network retry scheduling.

One shared build, separate PostgreSQL pairs per scenario, Go peers. Go creates
operations before the selected History receives completion. Compare 15 ordered
direct statuses and three Go replay records per leg; check all three histories
and four ownership replacements. Artifact `history-nexus-complete`. Results
pending; prior runs are not evidence for this revision.
