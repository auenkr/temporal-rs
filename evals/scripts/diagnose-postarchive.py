"""Describe file differences independently of the mandatory raw byte gate."""
import hashlib
import json
from pathlib import Path
import runpy
import sys

sdk = runpy.run_path(str(Path(__file__).with_name('check-sdk-canary.py')))
load, require = sdk['load'], sdk['require']
root, output = map(Path, sys.argv[1:])
missing = object()


def delta(a, b, path=''):
    if type(a) is type(b) and isinstance(a, (list, dict)):
        if isinstance(a, list):
            a, b = dict(enumerate(a)), dict(enumerate(b))
        for key in sorted(a.keys() | b.keys()):
            part = str(key).replace('~', '~0').replace('/', '~1')
            yield from delta(a.get(key, missing), b.get(key, missing), path + '/' + part)
    elif type(a) is not type(b) or a != b:
        yield {'pointer': path, 'old': a if a is not missing else '<absent>',
               'new': b if b is not missing else '<absent>'}


def ordered(value):
    return json.dumps(value, separators=(',', ':'), ensure_ascii=False)


def inspect(arm):
    folder = root / arm
    sql = (root / f'sql-{arm}.txt').read_text().splitlines()
    require(sql == ['0', '0', '0'], 'primary rows')
    census = load(folder / 'census.json')
    expected = [load(folder / (name+'-visibility.json'))['executions'][0]
                for name in ('archive-control', 'archive-target')]
    require(not census.get('nextPageToken') and sorted(census['executions'],
            key=lambda e: e['execution']['workflowId']) == expected, 'census')
    print(arm, 'SQL executions/current_executions/executions_visibility=0/0/0 census=2')
    stages = ('published', 'outage', 'retained')
    snapshots = {stage: {p.name: p for p in (folder/stage).iterdir()} for stage in stages}
    report = {}
    for name in sorted(set.union(*(set(v) for v in snapshots.values()))):
        files = {k: v[name] for k, v in snapshots.items() if name in v}
        hashes = {k: hashlib.sha256(p.read_bytes()).hexdigest() for k, p in files.items()}
        print(arm, name, ' '.join(k+'='+hashes.get(k, 'missing') for k in stages))
        values = {k: load(p) for k, p in files.items()}
        report[name] = {'sha256': hashes}
        for left, right in zip(stages, stages[1:]):
            key = left+'->'+right
            a, b = values.get(left, missing), values.get(right, missing)
            changes = list(delta(a, b))
            kind = ('json' if changes else 'identical' if hashes[left] == hashes[right]
                    else 'key-order' if ordered(a) != ordered(b) else 'formatting')
            report[name][key] = {'difference': kind, 'changes': changes}
            print(arm, name, key, kind, 'paths='+str(len(changes)))
            for entry in changes:
                print(arm, name, key, json.dumps(entry, sort_keys=True))
    (output / (arm+'.json')).write_text(json.dumps(report, indent=2)+'\n')


for arm in ('gggg', 'rggg', 'grgg', 'rrgg'):
    inspect(arm)
