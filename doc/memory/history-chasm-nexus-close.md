# Standalone Nexus termination and deletion

Based on d3d603d63. Production pick 44034857a follows the pinned Go
Nexus handler. Terminate uses the operation component's ordinary update,
including request ID replay, identity and reason. Delete uses the shared
CHASM execution removal path, which terminates a running root for deletion.

The disposable nexus_operation_close scenario starts two asynchronous
operations before each History replacement. Go → Go defines replay version
and transition deltas. Rust → Go, Rust → Rust and Go → Rust must match.
The scenario checks conflict status and unchanged SQL, both Describe forms,
explicit closed deletion and current running deletion, removal of the pointer,
execution and nodes, and repeat deletion status. No public Frontend routing,
passive namespace, visibility index or external endpoint claim.

The original b4047ff2e (52225604897) shares the missing Go helper in
Describe run 52225073568. Go compiles all scenarios before selection.
303d7a77c restores the four-line extraction from e95097142. It is equivalent
to ac395bf4c on the Describe branch. Include only one copy.

Run 52225760793 job 161501889810 failed the replay comparison. Go → Go
and Rust → Go advanced DB version and transition by one each. Rust → Rust
and Go → Rust advanced neither. All four verified terminated outcome,
FailedPrecondition on conflict, running and closed removal and NotFound
on repeated deletion. Persist the touched root on successful replay,
reserving close time and retention scheduling for the first termination.
Actions 52227231144 passed at bb22527fa with the unchanged comparison.
All four pairs matched pinned Go at replayDB=1 and replayTransition=1
and retained the conflict, terminal outcome and both deletion gates.

From be268a7e4 apply b9309e01e, d3d603d63, ac395bf4c,
44034857a, b4047ff2e, 81ac6b945 and bb22527fa in order. Skip 303d7a77c
because ac395bf4c already supplies the helper. Keep 81ac6b945 for the
documentation context in bb22527fa. Apply this combined evidence note
last and omit the superseded pending note 339b36230. Describe passed separately in
52225752588 at ac395bf4c. Neither run verifies a later integration tree.
