"""Check paired public completions after both bootstrap jobs pass."""
from collections import Counter
import json
import os
from pathlib import Path
import sys

root = Path(sys.argv[1])
admin = '/temporal.server.api.adminservice.v1.AdminService/'
operator = '/temporal.api.operatorservice.v1.OperatorService/'
required = {prefix + method for prefix in (admin, operator)
            for method in ('AddOrUpdateRemoteCluster', 'RemoveRemoteCluster')}
required.add(operator + 'ListClusters')
for port in ('7233', '8233'):
    sides = {}
    for side in ('go', 'rust'):
        folder = root / side / port
        proof = json.loads((folder / 'target.json').read_text())
        if (proof['commit'] != os.environ['GITHUB_SHA'] or proof['phase'] != side
                or proof['address'] != '127.0.0.1:' + port or proof['scenario'] != 'frontend_bootstrap'
                or proof['inode'] <= 0 or proof['pid'] <= 0 or proof['other_services'] != 'go'):
            raise ValueError(proof)
        calls = sides[side] = Counter()
        for line in (folder / 'calls.tsv').read_text().splitlines():
            scenario, path, code = line.split('\t')
            if scenario != 'frontend_bootstrap':
                raise ValueError(line)
            if path in required:
                calls[path, code] += 1
    if sides['go'].keys() != sides['rust'].keys():
        raise ValueError(sides)
    for path in sorted(required):
        for code in sorted({'OK'} | {c for p, c in sides['go'] if p == path}):
            counts = [calls[path, code] for calls in sides.values()]
            if not min(counts):
                raise ValueError((port, path, code, counts))
            print(port, path, code, 'go', counts[0], 'rust', counts[1])
