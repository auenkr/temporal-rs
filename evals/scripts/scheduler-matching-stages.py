"""Check retained Matching outage lanes without starting services."""
import io
import json
import re
import subprocess
import zipfile

S = 10**9
pairs = [
    (52445287158, 18113757701, '0c158957ff2c2900e240b3b4265b2cbf87b479d9'),
    (52451934595, 18116627111, '11c87be93a44f8aa8e7a72949a3da5812f90766e'),
]


def check(files, lane, row):
    h, timeout, w, retry, target, verdict = files.read(f'temporal_{lane}-watcher.txt').decode().split()
    assert int(timeout) == 65*S
    h, w, retry, target = map(int, (h, w, retry, target))
    assert [h, w, retry, target] == [row[k+'_ns'] for k in ('heartbeat', 'wait', 'retry', 'target')]
    seen = row['observed_ns']
    expiry = h + int(timeout)
    history = files.read(lane+'-logs/08-history-go.log').decode(errors='replace')
    (run, cursor, assigned), = re.findall(
        rf'watcher-key run=([\w-]+) event=19 attempt=1 type=Heartbeat now=\d+ requested={expiry} cursor=(\d+) assigned=(\d+)', history)
    assigned = int(assigned)
    assert assigned == int(cursor) + 10**6
    assert len(re.findall(rf'watcher-key run={run} event=19 attempt=2 type=Heartbeat now=\d+ requested={retry+65*S} ', history)) == 1
    held = row['held_run']
    failed = re.findall(rf'target-fault run={held} request=([\w-]+) outcome=Unavailable at=(\d+)', history)
    (success, started), = re.findall(rf'target-fault run={held} request=([\w-]+) outcome=started at=(\d+)', history)
    ids = {request for request, _ in failed}
    assert len(ids) == 1 and success not in ids and max(int(t) for _, t in failed) < int(started) < w
    assert h < w < expiry <= assigned <= retry-S < retry <= target <= seen
    assert verdict == str(row['strict']).lower()
    assert row['strict'] == (row['strict_elapsed_ns'] <= 30*S) == (seen <= w+30*S)
    assert row['strict'] or w+30*S < expiry
    print(lane, *(f'{v/1e6:.3f}' for v in (
        int(started)-int(failed[0][1]), w-h, w+30*S-expiry, assigned-expiry,
        retry-assigned-S, target-retry, seen-target, seen-w)), verdict)
    if lane == 'baseline':
        matching = files.read('baseline-logs/01-matching-go.log').decode(errors='replace')
        (due, pickup), = re.findall(
            rf'watcher-pickup run={run} event=19 attempt=2 initial=1s scheduled=(\d+) pickup=(\d+) started={retry} err=<nil>', matching)
        received, = re.findall(rf'watcher-add run={run} event=19 received=(\d+) sync=true err=<nil>', matching)
        due, received, pickup = map(int, (due, received, pickup))
        assert assigned <= due-S <= due <= received <= pickup <= retry
        print('Go calc, dispatch to receipt, pickup, start ms',
              *((b-a)/1e6 for a, b in zip([assigned, due, received, pickup], [due-S, received, pickup, retry])))


print('lane redelivery waitAge leftAtExpiry assignedLag residual targetLag sqlLag totalObserved strict (ms)')
for run_id, artifact, sha in pairs:
    path = f'repos/auenkr/temporal-rs/actions/artifacts/{artifact}'
    source = json.loads(subprocess.check_output(['gh', 'api', path]))['workflow_run']
    assert (source['id'], source['head_sha']) == (run_id, sha)
    print(run_id, artifact)
    with zipfile.ZipFile(io.BytesIO(subprocess.check_output(['gh', 'api', path+'/zip']))) as files:
        rows = json.loads(files.read('watcher-phases.json'))
        for lane in ('baseline', 'rust_matching'):
            check(files, lane, rows[lane])
