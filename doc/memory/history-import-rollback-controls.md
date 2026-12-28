# Reconciled import rollback controls

M2 base `ff193a24c` (forced rollback). Take `2caf28b37` once, not the individual `c54ed489a`, `58ec156f3` or `606af0244` patches on top. The two M2 branches previously used `IMPORT_HANDLER_CRASH` for different behaviors. This candidate preserves its forced meaning on the base and gives manual release a distinct selector. Multiple rollback selectors are rejected. No Rust or pinned Go changes.

| Selector | Replacement | Run-specific AFTER INSERT |
| --- | --- | --- |
| `IMPORT_HANDLER_CRASH` | After rollback | Forced control: terminate marker holder if present, 120 s exception fallback |
| `IMPORT_MANUAL_ROLLBACK` | During wait | Sequence release only after observing the blocked shard lookup, 120 s safety bound |
| `IMPORT_NATURAL_ROLLBACK` | After rollback | Four-second sleep then normal return |
| `IMPORT_PENDING_ROLLBACK` | During wait | Eleven-second sleep then normal return |

Only manual mode creates or advances the sequence. Both overlapping modes require the same transactionid waiter blocked by the original marker holder on the shard FOR UPDATE across independent staging checks. Natural modes neither terminate the backend nor signal release. All four verify zero executions/current owners and four unchanged staged nodes, one successful commit with the unchanged token, then exact cold AlreadyExists, stable record and physical hashes and original blobs `[1 3 4 5]`.

Single Actions run `52180679981` at `2caf28b3773333cd229438a8296556c90e426540` passed all 16 cases on PostgreSQL 17.5 plus lost-response, interrupted staging and full import controls. Blocker → waiter PostgreSQL PIDs:

| History | Job | Manual | Pending natural |
| --- | --- | --- | --- |
| Go → Go | 161357132325 | 1804 → 1982 | 2143 → 2298 |
| Go → Rust | 161357132470 | 1976 → 2127 | 2303 → 2470 |
| Rust → Go | 161357132473 | 1511 → 1683 | 1843 → 2014 |
| Rust → Rust | 161357132122 | 1632 → 1817 | 1982 → 2167 |

The existing workflow push paths and manual dispatch remain intact. This tests shard acquisition during rollback, not simultaneous final commit RPCs. On descendants of the manual branch, reconcile the selector and gate rather than stacking both handler implementations.

## M2 integration

The integrated workflow explicitly selects manual takeover with
`IMPORT_MANUAL_ROLLBACK=true`. Earlier M2 callers using `IMPORT_HANDLER_CRASH`
for manual release must switch to the manual selector. The handler flag now
selects forced rollback. The concurrent commit and multi-host paths still
return before the rollback trigger is installed. The 16 results above apply
to the source revision only.
