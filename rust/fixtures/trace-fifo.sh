set -euo pipefail
[[ $GITHUB_ACTIONS == true && $ACK_TRACE == true ]]
cd rust/crates/temporal-matching/src/backlog
sed -i 's/^    id: QueueId,$/    pub(super) id: QueueId,/' db.rs
sed -i '/let Some(error) = response.outcome.error() else {/a\        eprintln!("FIFO outcome queue={} id={} result={:?}", core.db.id.name, task.info.task_id, response.outcome);' feeder.rs
sed -i -e '/let passed = self.ack_in_memory/a\        eprintln!("FIFO ack queue={} id={} watermark={} passed={} gc={} age_ms={}", self.core.db.id.name, task.info.task_id, state.ack_level, passed, state.is_deleting, (unix_nanos(\&*self.core.time) - state.last_deletion) / 1_000_000);' \
    -e 's/match self.core.until_stopped(deletion).await {/let result = self.core.until_stopped(deletion).await;\n        eprintln!("FIFO delete queue={} exclusive={} result={:?}", self.core.db.id.name, level.id + 1, result);\n        match result {/' fifo_reader.rs
test "$(grep -c 'FIFO ' fifo_reader.rs)" = 2
test "$(grep -c 'FIFO outcome' feeder.rs)" = 1
