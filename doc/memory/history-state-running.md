# Older closed roots behind running executions

`t3/history-state-running` extends the preserved safety branch at e4dce7cd3
(tested code e3315e81b). In Actions 52086948222 the pinned Go control
accepted a closed version 1 root behind a running version 11 execution.
Rust returned Unimplemented with `unsupported competing snapshot owner`.

Actions 52088451642 passed at 27d158f7b66123dfe8bc7545f34d1d5918fb68cb.
The `state_backfill` PostgreSQL comparison used Go 6f1263af4e13f70502187053004d4680d582e043
throughout job 161061295073 and swapped only standby History in 161061295391.
The owner check now includes a running execution with running status, active
namespace version and no new run ID. The linked closed root must still lose
the version and last-running-clock comparison. It uses BypassCurrent.

- A version 1 root arrived behind a running version 11 owner after failback.
- A version 11 root arrived behind a running version 11 owner with a strictly
  higher last-running clock. The fixture checks the clock order explicitly.
- The relay held the first raw history page for a version 1 root while
  ReplicateEventsV2 applied a real Go continue-as-new close and successor
  on the standby. A current-only lookup confirmed the running successor
  before page release. The Rust job retained 693c29bf-1d6a-453a-b9a2-fae18cca9c89
  and the Go job retained 6e48060c-f9d0-4d91-aafc-88a8f04829c8 after takeover.

Both jobs verified local events and PostgreSQL ownership, including the
superseded predecessor, root links, missing middle, running status, branch
and clock stability on replay, one initial root fetch and no duplicate
fetches through cold Go takeover. The existing six orders and three Rust
malformed snapshot tests also passed.

The controlled change occurs during the remote fetch, before Rust reads
the owner. It does not force an ownership change between the owner read
and database commit. No coverage is claimed for a newer incoming root,
running owners at stale namespace versions or sustained concurrent writers.
