"""Compare two unpacked SDK application loss ledgers across all four service roles."""
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile

here = Path(__file__).resolve().parent
sdk = runpy.run_path(str(here / 'check-sdk-canary.py'))
require, load = sdk['require'], sdk['load']
go, rust = map(Path, sys.argv[1:])
require((go / 'go-revision').read_text() == (rust / 'go-revision').read_text(), 'different Go pins')
for folder, suffix in ((go, 'g'), (rust, 'r')):
    expected = [arm for arm in sdk['ARMS'] if arm.endswith(suffix)]
    require((folder / 'arms.txt').read_text().splitlines() == expected, 'wrong recovery plan')
    require({p.name for p in folder.iterdir() if p.is_dir()} == set(expected), 'wrong recovery folders')
    for arm in expected:
        directory = folder / arm
        require({p.name for p in directory.iterdir() if p.is_dir()} == {'application'},
                f'{arm} unexpected recovery mode')
        for stage in ('before', 'after'):
            services = load(directory / f'{stage}.json')
            require(set(services) == set(sdk['ROLES']), f'{arm} {stage} service set')
            for role, code in zip(sdk['ROLES'], arm, strict=True):
                proc = services[role]
                require(proc['impl'] == {'g': 'go', 'r': 'rust'}[code], f'{arm} {stage} {role} fallback')
                if role == 'worker' and suffix == 'r':
                    require(proc.get('batch_namespace') == services['frontend']['namespace'],
                            f'{arm} {stage} worker scope')

seen, namespaces, results = set(), set(), {}
for folder, suffix in ((go, 'g'), (rust, 'r')):
    env = dict(os.environ, CANARY_APP_MIXED='true', CANARY_APP_RUST_WORKER=str(suffix == 'r').lower())
    # Replay both validators. Recompute dispatch into a separate output file.
    subprocess.run([sys.executable, here / 'check-sdk-app-loss.py', folder], env=env, check=True)
    dispatch = load(folder / 'dispatch.json')
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / 'dispatch.json'
        subprocess.run([sys.executable, here / 'check-sdk-dispatch.py', folder, out], env=env, check=True)
        require(load(out) == dispatch, 'dispatch replay mismatch')
    arms = [a for a in sdk['ARMS'] if a.endswith(suffix)]
    require((folder / 'sql-summary.txt').read_text().splitlines() == [a + ' SQL passed' for a in arms],
            'wrong SQL arms')
    for arm in arms:
        data = sdk['read'](folder / arm)
        runs = sdk['validate'](data, arm)
        worker = data['before.json']['worker']
        ns = worker['namespace']
        require(ns not in namespaces and seen.isdisjoint(runs), 'reused namespace or execution')
        namespaces.add(ns)
        seen.update(runs)
        lines = (folder / arm / 'sql-check.txt').read_text().splitlines()
        require(lines.count(f'{ns} verified executions=9 current=6 histories=9 visibility=9') == 1
                and lines.count('15 SQL rejection controls passed') == 1, 'SQL evidence')
        results[arm] = (sdk['outcomes'](data, runs), dispatch[arm])

require(set(results) == set(sdk['ARMS']), 'incomplete recovery matrix')
for index, role in enumerate(sdk['ROLES']):
    for arm in sorted(a for a in results if a[index] == 'g'):
        other = arm[:index] + 'r' + arm[index + 1:]
        outcomes, routes = results[arm]
        require(outcomes == results[other][0], f'{arm}/{other} outcome divergence')
        differences = [name for name in routes if routes[name] != results[other][1][name]]
        print(role.capitalize(), 'pair', arm, other, 'outcomes matched, observed routing differences',
              json.dumps(differences))
require(len(seen) == 144 and len(namespaces) == 16, 'incomplete comparison')
print('8 Worker pairs, 144 distinct closed runs, 16 SQL reports matched')
print('16 recovery arms, 48 application recoveries, 32 single-role comparisons matched')
