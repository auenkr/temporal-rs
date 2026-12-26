"""Aggregate completed, separately verified Frontend windows at one source revision."""
from collections import Counter, defaultdict
from pathlib import Path
import runpy
import json
import os
import sys

local_only = sys.argv[1:2] == ["--local-only"]
local = Path(sys.argv[2]) if local_only else Path("local")

coverage = runpy.run_path('evals/scripts/frontend-coverage.py')
workflow, operator, admin = ['/' + service + '/' for service in coverage['SERVICES']]
known = {line.split('\t')[0] for line in (local / 'inventory.tsv').read_text().splitlines()}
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


for directory in sorted((local / 'pairs').iterdir()):
    pair('local/' + directory.name, directory / 'go', directory / 'rust', known)
# The scenario verifies full status protos against pinned service errors before returning success.
left, right = [Counter({k: n for k, n in calls((local / 'pairs/frontend_config') / side).items()
                        if k[0] == 'frontend_config' and k[1] in limited}) for side in ('go', 'rust')]
counts = Counter(code for (_, _, code), n in left.items() for _ in range(n))
if left != right or counts != Counter(Unimplemented=27, InvalidArgument=11, NotFound=9):
    raise ValueError((counts, left - right, right - left))
if {p for _, p, code in left if code == 'Unimplemented'} != limited:
    raise ValueError('missing pinned handler rejection')
ok = {p for p, rows in observed.items() if any(code == 'OK' for _, _, code in rows)}
cluster = {prefix + name for prefix in (admin, operator) for name in ('AddOrUpdateRemoteCluster', 'RemoveRemoteCluster')}
cluster.add(operator + 'ListClusters')
expected_local = {p for p in known if p.startswith((workflow, operator))} - limited - cluster
expected_local.add(admin + 'DescribeCluster')
if len(expected_local) != 128 or not expected_local <= ok or limited & ok:
    raise ValueError(('single-cluster regression', sorted(expected_local - ok), sorted(limited & ok)))
print('Single-cluster required successes verified', len(expected_local), 'expected rejection calls', counts)
if local_only:
    sys.exit(0)
for name in ('admin_local', 'admin_remote'):
    folder = Path('admin') / name
    for phase in (("go", "rust", "go-return") if name == "admin_remote" else ("go", "rust")):
        proof = json.loads((folder / phase / "target.json").read_text())
        if (proof["commit"] != os.environ["GITHUB_SHA"] or proof["phase"] != phase
                or proof["scenario"] != name or proof["other_services"] != "go"):
            raise ValueError(proof)
    pair('admin/' + name, folder / 'go', folder / 'rust', {p for p in known if p.startswith(admin)})
admin_ok = {p for p, rows in observed.items() if any(source.startswith("admin/") and code == "OK"
                                                     for source, _, code in rows)}
expected_admin = {p for p in known if p.startswith(admin)} - limited - cluster
if admin_ok != expected_admin:
    raise ValueError(("Admin regression", sorted(expected_admin - admin_ok)))
for port in ('7233', '8233'):
    pair('bootstrap/' + port, Path('bootstrap/go') / port, Path('bootstrap/rust') / port, cluster)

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
