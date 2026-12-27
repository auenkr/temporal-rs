"""Offline audit of the frozen five-pair Actions capture, without running evals."""
import json
from pathlib import Path
import re
import runpy
import sys

root = Path(sys.argv[1])
timing = runpy.run_path(str(Path(__file__).with_name('scheduler-timing.py')))
original = (root / 'timing.md').read_text().splitlines()[4:]
failed = set()
for row in original:
    fields = row.split('|')
    pair, side = fields[1:3]
    folder = root / f'pair-{pair}'
    label = {'go': 'baseline', 'rust': 'rust_history'}[side]
    result = json.loads((folder / f'{label}.json').read_text())
    events = json.loads((folder / f'{side}-events.json').read_text())
    logs = folder / f'{label}-logs'
    console = folder / f'{side}.log'
    timing['analyze'](pair, folder, side, logs, console, int(result['status'] != 'passed'))
    assert events == json.loads((folder / f'{side}-events.json').read_text())
    corrected = timing['summary'][-1].split('|')
    launch, = [t for t, msg in events if msg.startswith('launch ')]
    refusals = [t for t, msg in events if msg.startswith('dial dial tcp 127.0.0.1:7234: connect: connection refused')]
    assert max(refusals) < launch and corrected[3] == f'{(max(refusals)-launch)/1e6:.3f}'
    assert fields[:3] == corrected[:3] and fields[4:] == corrected[4:]
    assert (fields[3] != corrected[3]) == (result['status'] == 'failed')
    if result['status'] == 'failed':
        failed.add((pair, side))
        calls = folder / 'history-peers' / side / 'calls.jsonl'
        replay = [c for c in map(json.loads, calls.read_text().splitlines()) if c['scenario'].endswith('_replay')]
        assert [c['method'].split('/')[-1] for c in replay] == ['CreateSchedule']*4 + ['DeleteSchedule']*4
        assert all(c['code'] == 'Unavailable' and not c['peer'] for c in replay)
        assert 'fallback cleanup connection error' in console.read_text()
        schedule, = set(re.findall(r'TaskQueue (once-[a-f0-9-]+)', console.read_text()))
        for path in logs.glob('05-history*'):
            matches = [line for line in path.read_text().splitlines() if schedule in line]
            print('replacement History', pair, side, len(matches), 'schedule matches', matches[:3])
        print('inventory', pair, side, [str(p.relative_to(folder)) for p in folder.rglob('*') if p.is_file()])
assert len(original) == 10 and failed == {('2','go'), ('2','rust'), ('4','go'), ('5','go')}
