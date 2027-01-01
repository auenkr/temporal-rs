"""Report nearest-rank timings without imposing a performance threshold."""
import math
import os
from collections import defaultdict
from pathlib import Path

samples = defaultdict(list)
for line in (Path(os.environ['RESULTS']) / 'migration-frontend.log').read_text().splitlines():
    if 'SQL start RPC' not in line or 'phase=wave' not in line:
        continue
    fields = dict(field.split('=', 1) for field in line.split() if '=' in field)
    wave, group = fields['phase'].split('-')
    samples[fields['impl'], group, fields['code']].append(int(fields['ms']))
for impl in ('go', 'rust'):
    for group, code, count in [('long', 'OK', 36), ('short', 'DeadlineExceeded', 18), ('cancel', 'Canceled', 18)]:
        times = sorted(samples[impl, group, code])
        if len(times) != count:
            raise RuntimeError(f'{impl} {group} expected {count} {code}, got {len(times)}')
        ranks = [times[math.ceil(p * count) - 1] for p in (0.5, 0.95, 1)]
        print(f'Pool distribution {impl} {group} {code} n={count} p50/p95/max ms={ranks}')
