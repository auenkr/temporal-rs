"""Aggregate completed, separately verified Frontend windows at one source revision."""
from collections import Counter, defaultdict
from pathlib import Path
import runpy
import json
import os

coverage = runpy.run_path('evals/scripts/frontend-coverage.py')
workflow, operator, admin = ['/' + service + '/' for service in coverage['SERVICES']]
known = {line.split('\t')[0] for line in Path('local/inventory.tsv').read_text().splitlines()}
limited = {workflow + name for name in ('DescribeDeployment', 'GetCurrentDeployment',
           'GetDeploymentReachability', 'SetCurrentDeployment', 'ListDeployments',
           'FetchWorkerConfig', 'UpdateWorkerConfig', 'TriggerWorkflowRule')}
limited.add(admin + 'ResendReplicationTasks')
observed = defaultdict(set)


def calls(folder):
    return Counter(tuple(row.split('\t')) for row in (folder / 'calls.tsv').read_text().splitlines())


def pair(source, left, right, allowed):
    for window, path, code in calls(left) & calls(right):
        if path in allowed:
            observed[path].add((source, window, code))


for directory in sorted(Path('local/pairs').iterdir()):
    pair('local/' + directory.name, directory / 'go', directory / 'rust', known)
for name in ('admin_local', 'admin_remote'):
    folder = Path('admin') / name
    for phase in (("go", "rust", "go-return") if name == "admin_remote" else ("go", "rust")):
        proof = json.loads((folder / phase / "target.json").read_text())
        if (proof["commit"] != os.environ["GITHUB_SHA"] or proof["phase"] != phase
                or proof["scenario"] != name or proof["other_services"] != "go"):
            raise ValueError(proof)
    pair('admin/' + name, folder / 'go', folder / 'rust', {p for p in known if p.startswith(admin)})
cluster = {prefix + name for prefix in (admin, operator) for name in ('AddOrUpdateRemoteCluster', 'RemoveRemoteCluster')}
cluster.add(operator + 'ListClusters')
for port in ('7233', '8233'):
    pair('bootstrap/' + port, Path('bootstrap/go') / port, Path('bootstrap/rust') / port, cluster)

# The scenario verifies full status protos against pinned service errors before returning success.
left, right = [Counter({k: n for k, n in calls(Path('local/pairs/frontend_config') / side).items()
                        if k[0] == 'frontend_config' and k[1] in limited}) for side in ('go', 'rust')]
counts = Counter(code for (_, _, code), n in left.items() for _ in range(n))
if left != right or counts != Counter(Unimplemented=27, InvalidArgument=11, NotFound=9):
    raise ValueError((counts, left - right, right - left))
if {p for _, p, code in left if code == 'Unimplemented'} != limited:
    raise ValueError('missing pinned handler rejection')
ok = {p for p, rows in observed.items() if any(code == 'OK' for _, _, code in rows)}
with Path('evidence/methods.tsv').open('w') as out:
    print('method', 'classification', 'source', 'scenario', 'status', sep='\t', file=out)
    for path in sorted(known):
        label = 'Go-limited' if path in limited else 'OK' if path in ok else 'missing OK'
        for row in sorted(observed[path] or {('-', '-', '-')}):
            print(path, label, *row, sep='\t', file=out)
for prefix, size in ((workflow, 123), (operator, 15), (admin, 52)):
    expected = {p for p in known if p.startswith(prefix)}
    print(prefix, len(expected), 'paired OK', len(expected & ok), 'Go-limited', len(expected & limited))
    if len(expected) != size:
        raise ValueError(prefix)
print('Unresolved namespace DLQ visibility divergence after SQL ID reuse. RPC success does not establish state equivalence.')
print('Missing OK', sorted(known - limited - ok))
if len(known) != 190 or ok != known - limited:
    raise SystemExit(1)
