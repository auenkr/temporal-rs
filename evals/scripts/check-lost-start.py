"""Verify the original logical start survived loss of its first successful reply."""
import os
from pathlib import Path

for label, owner in [('baseline', 'go'), ('rust_history', 'rust')]:
    logs = Path(os.environ['RESULTS']) / f'{label}-logs'
    if not (logs / f'08-history-{owner}.log').exists():
        raise ValueError(f'{label}: missing replacement {owner}')
    run = (logs / 'lost-start').read_text()
    lines = (logs / '01-matching-go.log').read_text().splitlines()
    calls = [dict(field.split('=', 1) for field in line.split()[1:])
             for line in lines if line.startswith('lost-start ')]
    print(label, calls)
    successes = [call for call in calls if call['code'] == 'OK']
    if len(successes) != 2:
        raise ValueError(f'{label}: expected dropped success and one successful replay')
    lost, replay = successes
    if (lost['drop'], replay['drop']) != ('true', 'false') or not lost['request']:
        raise ValueError(f'{label}: missing lost response')
    expected = dict(run=run, request=lost['request'], scheduled='2', started='3',
                    next='4', attempt='1', time=lost['time'])
    for call in successes:
        if any(call[key] != value for key, value in expected.items()):
            raise ValueError(f'{label}: inconsistent start {call} vs {expected}')
    print(label, 'replay ms', (int(replay['at']) - int(lost['at'])) / 1e6)
