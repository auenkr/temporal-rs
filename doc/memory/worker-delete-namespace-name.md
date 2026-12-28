# Worker deletion name selection

Base `b11f702fdb7b13d6c0fc5026501e63dc62bc3b9d`, implementation `38218c1edd9ce0955eef5b00b0aceda91dae8388`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`. [Actions 52219469434, job 161481728638](https://github.com/auenkr/temporal-rs/actions/runs/52219469434/job/161481728638) passed the Go mock capture, Rust integration test and Rust formatting check.

M7 can bind `temporal_worker::delete_namespace::GENERATE_DELETED_NAMESPACE_NAME` (`GenerateDeletedNamespaceNameActivity`) as a local activity. Pass the authoritative `MetadataManager` by reference to `generate_deleted_namespace_name(metadata, id, name)`. Decode two string inputs in that order and return a single string on success. Propagate errors with their display text. In Go service/worker/deletenamespace/workflow.go step 3 this follows MarkNamespaceDeletedActivity. Assign the returned string to DeletedNamespace and pass it as the third argument to RenameNamespaceActivity after ID and previous name. Shared registration, lifecycle, workflow scheduling and mutations remain outside this pick.

The original namespace is the lookup caller. Try suffixes starting with the first five ID bytes and stop before the full ID. At each length check the existing name before probing the candidate. A longer matching suffix is reached only if earlier candidates collide. Only NamespaceNotFound selects an available candidate. Generic NotFound and Unavailable stop the search with the lookup error.

The 11 shared fixtures in evals/scripts/delete-namespace-name.json compared ordered caller/name pairs, returned strings and error text byte for byte against Go. They include exhaustion, the five-byte limit, short and extended matching suffixes, collisions across a UUID hyphen and both lookup errors. The workflow sets DELETED_NAME_GO_TRACE for the full comparison. Without it the Rust test checks call counts and caller identity only. The fixtures assume ASCII namespace IDs and use mock lookups exclusively. No live metadata, namespace mutation, SDK replay or worker startup was tested.

## RenameNamespaceActivity

[Actions 52220501580, job 161485043637](https://github.com/auenkr/temporal-rs/actions/runs/52220501580/job/161485043637) passed on `612da7b01151414ed1495a2762dc8db6910406d7`. Eight scripted rename calls and the previous 11 selection cases matched the pinned Go mocks. Equal names return success without metadata or event gate access. Reusing old arguments after success still submits a rename and propagates NamespaceNotFound if the old name has disappeared. Unavailable propagates unchanged. Only successful writes evaluate a configured gate. An enabled gate emits namespace_renamed with the old namespace, ID and details.renamed_to.

M7 can bind `RENAME_NAMESPACE` locally to `rename_namespace(&metadata_manager, events, id, previous, new)` with three string inputs and no success payload. Supply a RenameEvents adapter for the dynamic gate and lifecycle logger, or None for an unconfigured gate. Preserve ServiceError on failure. The tests used scripted replies and captured event fields. No real namespace writes, telemetry backend or shared registration were exercised.

## MarkNamespaceDeletedActivity

[Actions 52221066841, job 161486854606](https://github.com/auenkr/temporal-rs/actions/runs/52221066841/job/161486854606) passed on `b6a2b97e043c3d1e95935b2126c6ea0f2d1699a1`. Seven mock mark traces, eight rename traces, eleven name selection traces and Rust formatting passed against the same Go pin.

Bind `MARK_NAMESPACE_DELETED` as a local activity with one string input after validation and before name generation. Await `mark_namespace_deleted(&metadata_manager, name)`, return no success payload and preserve ServiceError. Each invocation scopes the caller name across GetMetadata, GetNamespace by name and UpdateNamespace. The update uses the table version sampled before the read, even when the row's own version is different. Registered, deprecated and already deleted records all receive a Deleted write, preserving the global flag, ID, name, owner, config version and failover version. Metadata, read and write failures stop at the failing call. A subsequent invocation reads a fresh version.

All traces used mock metadata and synthetic details. The real manager adapter compiled but was never invoked. For a malformed row without namespace info Rust returns Internal defensively. Go assumes info exists and the production Rust manager validates it during reads. No shared registration, SDK execution or durable mutation was tested.
