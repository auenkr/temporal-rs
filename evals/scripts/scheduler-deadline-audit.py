"""Read retained paired scheduler artifacts. No service requests or new timing anchors."""
import calendar
import io
import json
import re
import subprocess
import time
import zipfile

SECOND = 1_000_000_000
ALIGNED = '11c87be93a44f8aa8e7a72949a3da5812f90766e'
EXIT = '2fb2f6c404b580ca68e8b9a1bf4da77b6e66802e'
PAIRS = [
    (52451934666, ALIGNED, 162259913090, 18116846659, 'go-to-rust'),
    (52451934666, ALIGNED, 162259913168, 18117311635, 'rust-to-go'),
    (52451934666, ALIGNED, 162259912839, 18116058933, 'rust-to-rust'),
    (52455668070, EXIT, 162272161380, 18118068977, 'exit-rust-to-go'),
]


def fetch(path):
    return subprocess.check_output(['gh', 'api', '--allow-escape-sequences',
                                    'repos/auenkr/temporal-rs/actions/' + path])


def nanos(stamp):
    date, fraction = stamp.rstrip('Z').replace('T', ' ').split('.')
    return calendar.timegm(time.strptime(date, '%Y-%m-%d %H:%M:%S')) * SECOND + int(fraction.ljust(9, '0'))


def check(pair, lane, row, archive, logs):
    def read(path):
        return archive.read(lane + '-logs/' + path).decode(errors='replace')

    owner = 'go' if lane == 'baseline' else pair.split('-')[-1]
    history = read(f'08-history-{owner}.log')
    matching = read('01-matching-go.log')
    ready, = re.findall(r'"ts":"([^"]+)","msg":"initial shards ready"', history)
    blocker, = set(re.findall(r' run=([\w-]+) ', ' '.join(row['blocker_calls'])))
    delivered, = re.findall(r'scheduler callback recovered run=' + blocker + r' delivered=([\d: .-]+) \+', logs)
    launch, heartbeat, wait, retry, target, seen = (
        row[k + '_ns'] for k in ('launch', 'heartbeat', 'wait', 'retry', 'target', 'observed'))
    assert row['wake_ns'] - row['request_ns'] == row['due_ns'] + 5 * SECOND - row['original_stop_ns']
    assert row['wake_ns'] <= launch <= nanos(ready) <= wait
    assert launch <= nanos(delivered) <= wait
    (workflow, scheduled, pickup), = re.findall(
        r'watcher-pickup run=([\w-]+) event=19 attempt=2 initial=1s scheduled=(\d+) pickup=(\d+) started='
        + str(retry) + r' err=<nil>', matching)
    scheduled, pickup = int(scheduled), int(pickup)
    expiry = heartbeat + 65 * SECOND
    (cursor, assigned), = re.findall(
        r'watcher-key run=' + workflow + r' event=19 attempt=1 type=Heartbeat now=\d+ requested='
        + str(expiry) + r' cursor=(\d+) assigned=(\d+)', history)
    cursor, assigned = int(cursor), int(assigned)
    assert assigned == cursor + 1_000_000
    assert expiry <= assigned <= scheduled - SECOND <= scheduled <= pickup <= retry <= target <= seen
    end = wait + 30 * SECOND
    assert row['strict'] == (row['strict_elapsed_ns'] <= 30 * SECOND)
    if row['strict']:
        assert seen <= end
    stage = next((name for name, stamp in [
        ('heartbeat', expiry), ('regeneration', assigned), ('processing', scheduled - SECOND),
        ('policy', scheduled), ('pickup', retry), ('target', target), ('SQL', seen)
    ] if end < stamp), 'inside')
    assert (stage == 'inside') == row['strict']
    values = [nanos(ready)-launch, nanos(delivered)-launch, wait-heartbeat, end-expiry,
              assigned-expiry, scheduled-SECOND-assigned, retry-scheduled, target-retry, seen-target]
    print(pair, lane, *(f'{v/1e6:.3f}' for v in values), stage, row['strict'])


print('pair lane ready callback waitAge leftAtExpiry assignedLag calculationLag pickupLag targetLag sqlLag firstOutside strict (ms)')
for run, sha, job, artifact, pair in PAIRS:
    source = json.loads(fetch(f'artifacts/{artifact}'))['workflow_run']
    assert (source['id'], source['head_sha']) == (run, sha)
    assert json.loads(fetch(f'jobs/{job}'))['run_id'] == run
    logs = fetch(f'jobs/{job}/logs').decode(errors='replace')
    with zipfile.ZipFile(io.BytesIO(fetch(f'artifacts/{artifact}/zip'))) as archive:
        rows = json.loads(archive.read('watcher-phases.json'))
        for lane in ('baseline', 'rust_history'):
            check(pair, lane, rows[lane], archive, logs)
