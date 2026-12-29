"""Reject corrupt copies without changing the retained batch ledgers."""
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile

here = Path(__file__).resolve().parent
report = runpy.run_path(str(here / 'diagnose-batch-handoff.py'))
load, require = report['load'], report['require']
require(os.getenv('GITHUB_ACTIONS') == 'true', 'Actions only')
base = Path(sys.argv[1]).resolve()


def reject(mode, arm, reason, mutate):
    source = base / mode
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for name in ('gggg', 'gggr'):
            original = report['retained_go'](source) if mode == 'aligned_rust' and name == 'gggg' else source / name
            if name != arm:
                (root / name).symlink_to(original)
                continue
            folder = root / name
            folder.mkdir()
            for path in original.iterdir():
                (folder / path.name).symlink_to(path)
            mutate(folder)
        (root / 'hostname.txt').symlink_to(source / 'hostname.txt')
        flags = {f'CANARY_BATCH_{name}': 'true' for name in ('SWAP', 'CHAIN', 'CAP', 'QUERY', 'ALIGNED')}
        flags.update(CANARY_BATCH_RESTART='false', CANARY_BATCH_EXPLICIT_SWAP=str(mode == 'explicit').lower())
        result = subprocess.run([sys.executable, here / 'check-batch-cancel.py', root],
                                env={**os.environ, **flags}, text=True, capture_output=True)
        require(result.returncode == 1 and f'{arm} handoff failed {reason}' in result.stdout.splitlines()
                and result.stderr.rstrip().endswith(f"ValueError: failed arms ['{arm}']"),
                f'unexpected rejection for {reason}: {result.stdout} {result.stderr}')
        print(mode, arm, 'rejected', reason)


def replace(path, text):
    require(path.is_symlink(), 'expected scratch link')
    path.unlink()
    path.write_text(text)


def change_checkpoint(folder):
    path = folder / 'stopped.json'
    data = load(path)
    data['PageToken'] = 'AQ=='
    replace(path, json.dumps(data))


def change_id(folder):
    path, = folder.glob('*-frontend-go.log')
    lines = path.read_text().splitlines()
    index = max(i for i, line in enumerate(lines) if line.startswith('batch-forward '))
    lines[index] = lines[index].rsplit(' ', 1)[0] + ' 00000000-0000-0000-0000-000000000000'
    replace(path, '\n'.join(lines) + '\n')


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp) / 'aligned_rust'
    root.mkdir()
    (root.parent / 'aligned.json').symlink_to(base / 'aligned.json')
    ref = load(base / 'aligned_rust' / 'retained-meta.json')
    ref['digest'] = 'sha256:' + '0' * 64
    (root / 'retained-meta.json').write_text(json.dumps(ref))
    try:
        report['retained_go'](root)
    except ValueError as exc:
        require(str(exc) == 'wrong retained Go archive', 'wrong provenance rejection')
        print('rejected mismatched retained Go digest')
    else:
        raise ValueError('accepted unrelated Go producer')

for arm in ('gggg', 'gggr'):
    reject('aligned_rust', arm, 'heartbeat cursor', change_checkpoint)
    reject('aligned_rust', arm, 'aborted requests', lambda folder: next(folder.glob('aborted-*')).unlink())
    reject('explicit', arm, 'explicit checkpoint', change_checkpoint)
    reject('explicit', arm, 'request ID', change_id)
