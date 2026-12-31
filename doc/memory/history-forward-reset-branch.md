# Forward History branch metadata after reset

At 87de24e74 the paired forward case covered ordinary persistence and
wait cursors on one branch. Rust rejected all branch byte differences
with “Invalid history continuation”. Pinned Go
6f1263af4e13f70502187053004d4680d582e043 calls ValidateBranchTokenForExecution
in service/history/api/token.go on ordinary continuations. Its default
settings replace differing metadata for the same tree and branch IDs.
The exhausted running long-poll path separately refreshes mutable state.

Reuse the reverse branch comparison for forward pagination. Check explicit
run mismatch before an empty branch. Validate branch identity before
reading the persistence page and carry the canonical token into the next
response. Keep the event bounds checks.

The PostgreSQL fixture resets at task completion 4. Both runs share [1,2]
on page one. Save the original and reset cursors, then deliberately remove
only the reset branch's ancestor list, retaining both IDs and the opaque
persistence bytes. On the replacement host, demand event 3 from the
ancestor and the original canonical branch bytes in the next cursor.
Drain [4,5] from the reset branch and replay both the untouched and
metadata-modified first cursor through [3,4,5]. Also check the exact
InvalidArgument messages for an empty branch, a conflicting explicit
run and substitution of the actual base branch.

[Actions run 53040826206](https://github.com/auenkr/temporal-rs/actions/runs/53040826206)
passed at 9c951b262. Both Go controls, Rust → Go and Go → Rust logged
metadata=replaced replay=ok and rejected the base branch with “request
branchToken is not current.” The test uses default validation and
replacement settings. It does not exercise shadow mode or storage migration.
