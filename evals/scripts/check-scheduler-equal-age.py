"""Run only on Actions against pinned, retained History and Matching pairs."""
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile

from scheduler_equal_age_sql import LIMIT, report

SHA = '11c87be93a44f8aa8e7a72949a3da5812f90766e'
PAIRS = [
    (52451934666, 18116058933, 'rust_history', (67040023359, 66777009712)),
    (52451934595, 18116627111, 'rust_matching', (67034182673, 67037193787)),
]


def reject(root, candidate, path, replacement):
    saved = path.read_bytes()
    try:
        if replacement is None:
            path.unlink()
        else:
            path.write_text(replacement)
        try:
            report(root, candidate)
        except (FileNotFoundError, ValueError) as error:
            print('Rejected', path.name, str(error))
        else:
            raise AssertionError(f'accepted invalid {path.name}')
    finally:
        path.write_bytes(saved)


def check(root, run, artifact, candidate, ages):
    api = f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/artifacts/{artifact}"
    source = json.loads(subprocess.check_output(['gh', 'api', api]))['workflow_run']
    if (source['id'], source['head_sha']) != (run, SHA):
        raise ValueError('unexpected evidence revision')
    lanes = ('baseline', candidate)
    with zipfile.ZipFile(io.BytesIO(subprocess.check_output(['gh', 'api', api+'/zip']))) as files:
        for lane in lanes:
            for suffix in ('', '.timing', '.phase'):
                name = f'temporal_{lane}-watcher.txt{suffix}'
                (root / name).write_bytes(files.read(name))
            for name in files.namelist():
                if name.startswith(lane+'-logs/') and name.endswith(('-frontend-go.log', '-matching-go.log', '-matching-rust.log')):
                    (root / name).parent.mkdir(exist_ok=True)
                    (root / name).write_bytes(files.read(name))
    env = dict(os.environ, RESULTS=str(root), SCHEDULER_ALIGN_HEARTBEAT='true',
               SCHEDULER_MATCHING_PAIR=str(candidate == 'rust_matching').lower())
    for script in ('watcher-ages.py', 'scheduler_equal_age_sql.py'):
        subprocess.run([sys.executable, Path(__file__).with_name(script)], env=env, check=True)
    data = json.loads((root / 'scheduler-equal-age-sql.json').read_text())
    for lane, projection in zip(lanes, data['projections'], strict=True):
        row = data['actual'][lane]
        if row['strict'] is not (lane == 'baseline') or projection['anchor'] != lane:
            raise AssertionError('changed verdict or anchor')
        age = row['wait_age_ns']
        if projection['deadline_age_ns'] != age + LIMIT or projection['wait_age_ns'] != age:
            raise AssertionError('changed SQL window')
        if projection['sql_offset_ns'] != dict(zip(lanes, [a-age for a in ages])):
            raise AssertionError('wrong common-age offsets')
    path = root / 'watcher-phases.json'
    for key in (None, 'observed_ns', 'strict'):
        rows = json.loads(path.read_text())
        if key is None:
            del rows[candidate]
        elif key == 'strict':
            rows[candidate][key] = True
        else:
            del rows[candidate][key]
        reject(root, candidate, path, json.dumps(rows))
    timing = root / f'temporal_{candidate}-watcher.txt.timing'
    reject(root, candidate, timing, None)
    reject(root, candidate, timing, ' '.join(timing.read_text().split()[:5]))
    print('Verified', run, artifact, candidate, 'and five rejection controls')


if os.getenv('GITHUB_ACTIONS') != 'true':
    raise SystemExit('requires Actions')
for pair in PAIRS:
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory), *pair)
