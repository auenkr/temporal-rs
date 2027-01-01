"""Correlate confirmed-down calls with Frontend's attempts before recovery."""
import os
from pathlib import Path

root = Path(os.environ['RESULTS'])


def records(name, marker):
    for line in (root / name).read_text().splitlines():
        if marker in line:
            yield dict(field.split('=', 1) for field in line.split() if '=' in field)


attempts = list(records('sql-history-trace.log', 'SQL History invoke'))
seen = set()
for rpc in records('migration-frontend.log', 'phase=down '):
    start = int(rpc['start_us'])
    end = start + (int(rpc['ms']) + 1) * 1000
    calls = [a for a in attempts if a['request'] == rpc['request'] and start <= int(a['start_us']) < end]
    case = rpc['impl'], rpc['budget_ms']
    print('SQL outage', case, rpc['code'], rpc['ms'], 'ms, History calls', len(calls))
    if rpc['code'] != 'Unavailable' or rpc['ctx'] != '<nil>' or len(calls) < 2 or any(a['ctx'] != '<nil>' for a in calls):
        raise RuntimeError(f'expected retry and server error before deadline: {rpc} {calls}')
    seen.add(case)
if seen != {(impl, budget) for impl in ('go', 'rust') for budget in ('800', '5000')}:
    raise RuntimeError(f'incomplete outage cases: {seen}')
