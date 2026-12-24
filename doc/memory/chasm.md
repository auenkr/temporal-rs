# CHASM (`temporal-chasm`)

Port of `go/chasm/*.go`; `service/history/hsm` follows in the same crate.
`transition_history.rs` belongs to M6. Status: design; see "Steps" for what exists.

Go gives every new workflow a CHASM root node by default, so history cannot load
a run written by Go without this crate.

## Persisted format

- **Paths.** Names are joined with `$`; `#` stands before the last segment if the
  parent is a collection. `\` escapes `\`, `$` and every character up to `#`. An
  empty name, a trailing escape and U+FFFD are errors. The root path is `""`.
- **Type IDs.** Farm fingerprint32 of `library.name`. 0 is reserved and a
  collision is a registration error. Names match `^[A-Za-z_][A-Za-z0-9_]*$`.
- **Reserved nodes.** `__chasm` is a reserved prefix. `__chasm_requestIDs` is a
  data node below the root.
- **No nodes at all** means a workflow root, which is synthesized on load.
- **Blobs.** A nil message is a Proto3 blob without data; a missing or empty blob
  decodes to the zero message. An empty collection has no node.
- **Immediate tasks** carry Go's zero time as scheduled time, not a missing field.
- **Task status** belongs to one cluster: it is reset in replicated snapshots and
  kept by merging when a mutation carries the same task.
- **References.** The root's reference has no initial versioned transition. A Nexus
  callback token is raw URL base64 of `NexusOperationCompletion`, or of a bare
  `ChasmComponentRef` in the old form. Both must be accepted.

## Rust design

Go finds fields, collections and parents by reflection and compares the struct
with the tree when a transaction closes. Rust changes the tree directly.

| Go | Rust | Reason |
|----|------|--------|
| Node pointers | Map of nodes with IDs that are never reused | No cycles; an old handle is an error, not another node |
| Component struct with `Field`, `Map`, `ParentPtr` | Marker type with `type Data` (a protobuf message) and a constant list of fields | No reflection and no derive macro |
| Methods on the component | Associated functions taking a context and `Handle<Self>` | Data stays in the tree, borrowed through the context |
| `syncSubComponents`, deferred pointers | Not needed: children are created, replaced and removed through the context | The structure is always current |
| `ParentPtr[Interface]` | The registry maps (component type, `dyn Trait`) to an implementation | Libraries stay independent |
| Task handlers found by Go type | `PureTaskHandler`, `SideEffectTaskHandler` with `type Component` and `type Task`, found by `TypeId` | Checked at compile time |
| `NodeBackend` kept in the tree | `&mut dyn NodeBackend` passed to each call | Mutable state owns the tree and is the backend |
| Panics in `Get` | `Result` | A damaged tree must not stop the process |

`Context` reads; `MutableContext` also has `data_mut`, which marks a node as
changed.

**Difference from Go:** Go marks every component read through a mutable context as
changed; Rust marks only what `data_mut` touches. Entry points that load a
component with a mutable context mark it as Go does. Where a library relies on the
broader rule, the comparison with Go must show it.

Node types that are not registered are written back unchanged. Using one is an
error, as in Go, so runs with callbacks or Nexus operations are refused until
those libraries are ported.

All methods are synchronous. After an error the caller drops mutable state.

## Close of a transaction

`prepare_close`, before mutable state builds its mutation:
1. Refuse on a passive cluster if a speculative transition is pending.
2. Run immediate pure tasks.
3. Update execution state from the root's lifecycle (not for workflows).
4. Generate a visibility task if search attributes, memo or lifecycle changed.
5. Serialize changed nodes with the new versioned transition.
6. Drop tasks that are no longer valid; add new ones, numbered across the tree.

`finish_close`: serialize again, record principals, create physical tasks (all
side effect tasks, but only the earliest pure task of the tree), and return the
updated nodes and deleted paths.

## Steps

1. Path encoding, references, callback token, registry, tree with load, close,
   snapshot and replication, request IDs, visibility, workflow root with signals.
2. Pure and side effect task execution, speculative transitions, time skipping,
   `close_if_clean`, engine.
3. HSM.

Proof: ports of Go's tree tests, and trees written by one side, changed by the
other and compared, including the calls to the backend. All registered type IDs
are compared as well.
