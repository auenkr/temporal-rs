"""Replay the complete application-loss matrix and reject incomplete retained copies."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

checker = Path(__file__).with_name('compare-sdk-workers.py')
go, rust = map(Path, sys.argv[1:])
subprocess.run([sys.executable, checker, go, rust], check=True)


rejections = []


def reject(reason):
    result = subprocess.run([sys.executable, checker, *copies], capture_output=True, text=True)
    if result.returncode != 1 or not result.stderr.rstrip().endswith('ValueError: ' + reason):
        raise RuntimeError(f'expected rejection {reason}, got {result.returncode}: {result.stderr}')
    rejections.append(reason)


with tempfile.TemporaryDirectory() as tmp:
    copies = [shutil.copytree(source, Path(tmp) / suffix) for source, suffix in ((go, 'g'), (rust, 'r'))]
    for folder in copies:
        plan = folder / 'arms.txt'
        original = plan.read_text()
        arms = original.splitlines()
        plan.write_text(original + arms[0] + '\n')
        reject('wrong recovery plan')
        plan.write_text(original)
        for arm in arms:
            directory = folder / arm
            removed = directory.rename(Path(tmp) / 'excluded')
            reject('wrong recovery folders')
            removed.rename(directory)
        directory = folder / arms[0]
        (directory / 'live').mkdir()
        reject(f'{arms[0]} unexpected recovery mode')
        (directory / 'live').rmdir()
        for stage in ('before', 'after'):
            path = directory / f'{stage}.json'
            original = path.read_text()
            for role in ('frontend', 'history', 'matching', 'worker'):
                manifest = json.loads(original)
                del manifest[role]
                path.write_text(json.dumps(manifest))
                reject(f'{arms[0]} {stage} service set')
                manifest = json.loads(original)
                proc = manifest[role]
                proc['impl'] = 'go' if proc['impl'] == 'rust' else 'rust'
                path.write_text(json.dumps(manifest))
                reject(f'{arms[0]} {stage} {role} fallback')
            if folder == copies[1]:
                manifest = json.loads(original)
                del manifest['worker']['batch_namespace']
                path.write_text(json.dumps(manifest))
                reject(f'{arms[0]} {stage} worker scope')
            path.write_text(original)
    copies.reverse()
    reject('wrong recovery plan')
print(f'{len(rejections)} matrix rejections passed including every arm exclusion and each role at both stages')
