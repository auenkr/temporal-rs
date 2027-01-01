"""Instrument only the disposable Actions checkout before the Rust build."""
import os
from pathlib import Path

if os.environ.get('GITHUB_ACTIONS') != 'true' or os.environ.get('MIGRATION_SQL_TRACE') != 'true':
    raise RuntimeError('expected focused SQL trace job')


def patch(file, old, new):
    path = Path('crates') / file
    text = path.read_text()
    if text.count(old) != 1:
        raise RuntimeError(f'unexpected trace site {file}: {old}')
    path.write_text(text.replace(old, new))


def mark(stage, key):
    return ('eprintln!("SQL Rust us={} task={:?} stage=' + stage + ' key={}", '
            'std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_micros(), '
            'tokio::task::try_id(), ' + key + ');\n')


history = 'temporal-history/src/'
site = 'self.controller\n            .shard_of_workflow(namespace, workflow)?\n            .engine()\n            .await'
patch(history + 'handler.rs', site, mark('engine', 'workflow') + 'let result = ' + site + ';\n' + mark('engine-return', 'workflow') + 'result')
site = 'let mut current = match self.create_run(&shard, state, previous.as_ref()).await {'
patch(history + 'engine/start.rs', site, mark('create', 'workflow_id') + site)
site = 'let snapshot = &mut request.new_workflow_snapshot;\n            let write = shard'
patch(history + 'shard/write.rs', site, mark('permit', 'workflow_id') + site)
site = 'let result = with_timeout(create).await;'
patch(history + 'shard/write.rs', site, mark('acquired', 'workflow_id') + site + mark('write-return', 'workflow_id'))
site = 'if state.phase != from {\n            tracing::info!'
patch(history + 'shard/context.rs', site, 'if state.phase != from {\n' + mark('phase', 'format!("{}:{:?}", self.id, state.phase)') + 'tracing::info!')
# Expose the two awaits in sqlx 0.8.6 Pool::begin without changing pool options.
for driver in ('Postgres', 'MySql'):
    site = f'Pool::{driver}(p) => p.begin().await.map(TxInner::{driver}),'
    patch('temporal-persistence/src/sql/db.rs', site,
          f'Pool::{driver}(p) => async {{\n' + mark('pool', 'op') +
          'let conn = p.acquire().await?;\n' + mark('connected', 'op') +
          f'sqlx::Transaction::<sqlx::{driver}>::begin(conn, None).await.map(TxInner::{driver}) }}.await,')
