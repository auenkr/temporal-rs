"""Bind each pair of held SQL snapshots to the released and completed SDK run."""
import json
import os
import sys
import uuid
from pathlib import Path

root = Path(sys.argv[1])
mode = os.environ['CANARY_CRASH']
if mode not in ('true', 'false') or os.getenv('CANARY_ACTIVITY_CRASH') == 'true':
    raise ValueError('expected a signal-wait handoff')
crash = mode == 'true'
seen = set()
for arm in ('frontend', 'history', 'matching', 'worker'):
    live = root / arm / 'live'
    if len(list(live.glob('*-sql.json'))) != 4:
        raise ValueError(f'{arm}: incomplete SQL snapshot set')
    for workflow in ('canary-01', 'canary-02'):
        before, after = [json.loads((live / f'{workflow}-{stage}-sql.json').read_text())
                         for stage in ('before', 'after')]
        released = json.loads((live / f'{workflow}.resume').read_text())
        ledger = json.loads((root / arm / f'{workflow}.result').read_text())
        run = before['Run']
        record = live / f'{workflow}-death.json'
        if crash:
            death = json.loads(record.read_text())
            if (death['role'], death['workflow'], death['run'], death['signal']) != (arm, workflow, run, 'SIGKILL'):
                raise ValueError(f'{arm}/{workflow}: SQL and SIGKILL identity mismatch')
        elif record.exists():
            raise ValueError(f'{arm}/{workflow}: unexpected SIGKILL evidence')
        if (before != after or before['Workflow'] != workflow or run in seen
                or [workflow, run] != released or released != ledger[:2]
                or before['Shard'] < 1 or len(bytes.fromhex(before['HistorySHA256'])) != 32):
            raise ValueError(f'{arm}/{workflow}: SQL handoff mismatch')
        for key in ('Run', 'Branch', 'Namespace'):
            if str(uuid.UUID(before[key])) != before[key]:
                raise ValueError(f'{arm}/{workflow}: invalid {key}')
        for stage in ('before', 'after'):
            events = json.loads((live / f'{workflow}-{stage}-open' / f'{run}.json').read_text())['events']
            if len(events) < 4 or len(events) + 1 != before['Next']:
                raise ValueError(f'{arm}/{workflow}: SDK prefix mismatch')
        seen.add(run)
        print(arm, workflow, run, 'unchanged SQL snapshots linked to SDK release and ledger')
print('16 open SQL snapshots across 8', 'SIGKILL' if crash else 'graceful', 'signal-wait handoffs verified')
