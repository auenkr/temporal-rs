# Retained rejection evidence regression checks

The frozen join derives outcomes but does not require these two methods to
remain rejection-only on `04467fbd5`. The swap job counts each named marker
across three phases, so a missing observation offset by a duplicate in a
different phase could preserve totals. Leave both producers and the frozen
join unchanged.

The isolated replay reads `52189118720` / `18008016384` for strict JSON and
TSV classification plus default HANDOFF errors, and `52195104232` /
`18010820711` for the ordered control and mixed traces. Require each original
before mutating in-memory copies. Check the three exact errors per method,
absence of successes and unmatched rows, phase owners, direct status and
peer, reload records, per-case persistence and effects markers and delayed
checks. The traces attest to the fixture's assertions, not independent wire
captures of request bodies or database contents. Never join the two revisions
for method credit. Artifact expiration blocks replay; do not substitute runs.

Actions-only replay pending. No service runs or production changes.
