# History import integration queue

## Pending live Ringpop discovery

On wip/m2-seven-routes at 646a3f90e the discovery fixture is absent.
The range bcdd773a3..dd9beead0 from t3/history-import-dynamic does
not apply cleanly to either the History import workflow or its Go fixture.
Preserve the integrated cold overlap and rejection swaps. Reconcile the
automatic route and default retry controls through 9c6fdb0c7, lost reply
92c833834 and routed raw read d034da4d9 before merging 28ea5fb7b
and its documentation dd9beead0. The workflow overlay is required to
expose the pinned resolver constructor. No production changes are queued.

Actions 52148546403 passed all four owner pairs on
28ea5fb7b4b21644a37c55ec3e814a664877655a. The source test uses pinned
Go callers, Frontend gossip bootstrap and extended retries. It leaves
Rust callers, full monitor database bootstrap and default retry survival
unverified. Include discovery in the next combined import run once the
controls are reconciled. No combined verification is claimed here.

## Default retries with live discovery

After dd9beead0, queue cba30a77b and evidence 11929bd3c from
t3/history-import-dynamic-default. Keep static and extended controls.
Actions 52152168436 passed all four directions at cba30a77b. With
DISCOVER_IMPORT and DEFAULT_IMPORT enabled together, each pinned Go
client exhausted two attempts against 7234 with Unavailable. After
resolver convergence and verified rollback, one explicit call per
client yielded one commit. Duplicate replay preserved cold nodes
[1 3 4 5]. This requires caller recovery and leaves Rust callers untested.

## Lost success with live discovery

After 11929bd3c, queue 3d2519410 and evidence e68e67d4d from
t3/history-import-dynamic-lost-ok. The fixture and workflow still need
the earlier discovery controls on M2. Actions 52156338827 passed all
four owner pairs at 3d2519410. The pinned Go caller saw Unavailable
after the owner had committed. The cold survivor returned nodes
[1 3 4 5] before replay. History and Frontend duplicate requests returned
AlreadyExists and preserved the same nodes and single commit. Verify
durable state before distinguishing this case from rollback. Rust callers
and arbitrary transport failures remain outside the comparison.

## Overlapping History and Frontend duplicate replay

After e68e67d4d, queue 771728074 and evidence 085a550b0. Actions
52159485303 passed at 771728074 on all four owner pairs. The Go
clients held outbound payloads until both requests were observed with
neither result delivered. Both received AlreadyExists and the snapshot
and raw nodes [1 3 4 5] remained unchanged. This establishes client
overlap only. Keep the sequential controls after this check. The marker
is absent at 39f6670ad and e1edf6ac6. Coordinate with the bounded import
owner before the next combined verification.
