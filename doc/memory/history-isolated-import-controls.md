# Structured import controls versus standby console evidence

At `ad4556808`, `evals/scripts/history-isolated-evidence.py` already checks
four successful ReplicateEventsV2 rows per structured target, peer 8234,
listener address and positive inode, positive role PIDs, Go standby grouping,
Rust process separation and executable basename. Its import mutation only
changed the active target revision. It does not consume `standby-peer-*`
console archives. The producer checks socket inode ownership via `/proc`
before and after; the archive validator cannot independently reobserve it
or identify an arbitrary replacement unique Rust PID from topology alone.

Commit `78bd9952` adds negative controls for each standby implementation:
wrong peer, zero listener inode, frontend PID substituted for History and
opposite executable. [Replay 52188372153](https://github.com/auenkr/temporal-rs/actions/runs/52188372153)
at `db6958fb` accepted the original four structured archives from run
52172275731 (`a2b622ad2`) and rejected all eight changes plus the existing
revision control. Take the script commit alone for the shared validator.

Separately, `t3/history-standby-archive` at `9b03d3a5` documents replay
52188147501 of producer 52186084166 (`51c875ede`): two digest-pinned text
archives, five successes each, exact recorded PIDs and paths, 16 rejected
mutations. Neither replay ran producers, modified strict results, or adds
evidence to frozen `04467fbd5`.
