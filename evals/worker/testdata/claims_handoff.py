"""Disposable two-cutover canary. The launcher remains the sole process owner."""
import json
import os
from pathlib import Path
import subprocess as sp
import sys
import tempfile
import time
import uuid

if not __debug__ or os.getenv('GITHUB_ACTIONS') != 'true' or os.getenv('SQL_HOST') != '127.0.0.1':
    raise SystemExit('requires isolated Actions fixture')

arm = os.environ['ARM']
assert arm in ('gggg', 'gggr') and os.environ['MEMBERSHIP_CHANGE'] == 'stable'
base = Path(os.environ['RESULTS']) / arm
probe = os.environ['CLAIMS_PROBE']
dual = os.getenv("RESTORE_ORDER")
delayed = os.getenv('DELAY_SOURCE_EXIT') == 'true'
flight = os.getenv('INFLIGHT') == 'true'
lost = os.getenv('LOSE_REPLY') == 'true'
window = os.getenv('LOSS_WINDOW') == 'true'
assert not window or lost
assert not lost or flight
assert not flight or delayed
assert not delayed or dual
if dual:
    import dual_handoff as journal


def wait(path, process=None):
    deadline = time.monotonic() + 150
    while not path.exists():
        if time.monotonic() > deadline or (process and process.poll() is not None):
            raise RuntimeError(f'launcher stopped or timed out before {path}')
        time.sleep(0.01)


# Called synchronously by the pinned launcher after SIGKILL, wait and stopped.json.
if len(sys.argv) == 2:
    root = Path(sys.argv[1])
    assert root in (base, base / 'second')
    if dual:
        prepared = sp.run([sys.executable, Path(__file__).with_name("planned_guard.py"), root, "--prepare-only"])
        assert prepared.returncode == 43
    (root / 'claims.request').touch(exist_ok=False)
    wait(root / 'claims.recovered')
    sp.run([sys.executable, Path(__file__).with_name('planned_guard.py'), root], check=True)
    (root / 'claims.verified').touch(exist_ok=False)
    wait(root / 'claims.launch')
    sys.exit(0)


class Supervisor:
    def __init__(self, **env):
        lock = directory / f'lock-{len(sessions)}'
        lock.touch(exist_ok=False)
        self.proc = sp.Popen([probe, '--ignored', '--exact',
                              'deployment::ecs_loopback::supervise_cutover', '--nocapture'],
                             env=dict(PG_CLAIMS='127.0.0.1:55439', CUTOVER_LOCK=str(lock), **env),
                             stdin=sp.PIPE, stdout=sp.PIPE, text=True)
        sessions.append(self.proc)
        self.expect('online')

    def expect(self, expected, command=None):
        if command:
            print(command, file=self.proc.stdin, flush=True)
        for line in self.proc.stdout:
            if 'supervisor=' in line:
                result = line.split('supervisor=', 1)[1].strip()
                print(self.proc.pid, command, result, flush=True)
                assert result == expected, (command, result, expected)
                return
        raise RuntimeError('lost supervisor')

    def join(self):
        self.proc.stdin.close()
        assert self.proc.wait(timeout=3) == 0


def sql(statement):
    return sp.check_output(['psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1',
                            '-p', '55439', '-U', 'postgres', '-d', 'postgres', '-c', statement],
                           text=True).strip()


def start():
    sp.run(['pg_ctl', '-D', data, '-l', directory / 'pg.log', '-w', '-o',
            f'-h 127.0.0.1 -p 55439 -k {directory}', 'start'], check=True)


def confirm_exit(pid, epoch, root, launcher):
    wait(root / 'claims.request', launcher)
    assert json.loads((root / 'reaped.json').read_text()) == pid and not Path(f'/proc/{pid}').exists()
    point = json.loads((root / 'stopped.json').read_text())
    assert point['Visible'] == point['SuccessCount'] == 4 * epoch


def source_state(pid, root, launcher, *, running=False):
    proc = Path(f'/proc/{pid}')
    deadline = time.monotonic() + 2
    while True:
        fields = (proc / 'stat').read_text().rsplit(')', 1)[1].split()
        assert int(fields[1]) == launcher.pid and launcher.poll() is None
        if fields[0] in (("R", "S", "D") if running else ("T",)):
            break
        assert time.monotonic() < deadline
        time.sleep(0.01)
    assert not any((root / name).exists() for name in ('reaped.json', 'replacement.json', 'claims.launch'))
    return fields[19]  # /proc stat field 22, process start time


def request_key(epoch, source, root):
    key = (root / 'admitted').read_text()
    pair, request = key.split()
    workflow, run = pair.split('/')
    ns = source['namespace']
    assert request == str(uuid.uuid5(uuid.UUID(int=0), f'{ns}-cancel-job:cancel:{workflow}:{run}'))
    assert key == (base / f'dispatch-{4*epoch}').read_text()
    assert not (base / 'unexpected-flight').exists()
    return key


def check_intent(source, key, confirmed):
    pair, request = key.split()
    target = str(uuid.UUID(pair.split('/')[1]))
    row = sp.check_output(['psql', '-XAt', '-v', 'ON_ERROR_STOP=1', journal.url, '-c',
        f"SELECT request,confirmed,winner FROM batch_journal.intent WHERE target='{target}'"], text=True).strip()
    expected = f'{request}|t|{request}' if confirmed else f'{request}|f|'
    assert row == (expected if source['impl'] == 'rust' else ''), row


def cutover(current, epoch, root, launcher):
    wait(root / ('admitted' if flight else 'pause.request' if delayed else 'claims.request'), launcher)
    source = json.loads((base / ('before.json' if epoch == 1 else 'replacement.json')).read_text())['worker']
    pid = source['pid']
    if flight:
        birth = source_state(pid, root, launcher, running=True)
        key = request_key(epoch, source, root)
        check_intent(source, key, False)
    elif delayed:
        birth = source_state(pid, root, launcher)
        partial = json.loads((root / 'partial.json').read_text())
        assert partial['Visible'] == partial['SuccessCount'] == 4 * epoch
    else:
        confirm_exit(pid, epoch, root, launcher)
    replacement = root / 'replacement.json'
    state = 'SELECT owner,epoch,backend FROM eval_admission'
    before = sql(state)
    owner, number, _ = before.split('|')
    assert int(number) == epoch and not replacement.exists()
    # A synthetic reservation has no provider request. Only its creator can
    # prove this and resolve it, after the old supervisor and Worker are joined.
    if delayed:
        # The external launcher owns this child. Model its registration in
        # the disposable admission row, with no other claim masking the PID.
        current.expect('ok', 'reserve-external')
        current.expect('ok', f'register-external {pid}')
        current.expect('denied', f'register-external {pid + 1}')
        assert sql(f"SELECT child_pid FROM eval_admission WHERE owner='{owner}' AND epoch={epoch} AND child_pending") == str(pid)
    else:
        sql("INSERT INTO eval_ecs_claims VALUES ('fixture','canary','never-sent')")
    peer = Supervisor()
    if dual:
        plan = base.parent / ("plan.json" if epoch == 1 else "later-plan.json")
        saved = journal.stop()
    sp.run(['pg_ctl', '-D', data, '-m', 'fast', '-w', 'stop'], check=True)
    current.expect('unavailable', 'release')
    peer.expect('unavailable', 'acquire')
    current.join()
    peer.join()
    assert not replacement.exists()
    if flight:
        assert source_state(pid, root, launcher, running=True) == birth
        (root / 'forward').touch(exist_ok=False)
        effect = root / ('lost' if lost else 'committed')
        wait(effect, launcher)
        assert effect.read_text() == key
        assert source_state(pid, root, launcher, running=True) == birth
        print(f'{source["impl"]} PID={pid} History accepted {key} with both stores offline', flush=True)
        if window:
            started = time.monotonic()
            time.sleep(3)
            (root / 'window-closed').touch(exist_ok=False)
            elapsed = time.monotonic() - started
            drops = list(root.glob('discarded-retry-*'))
            assert drops and not (root / 'retry-permit').exists()
            assert not replacement.exists() and not (root / 'pause.request').exists()
            assert source_state(pid, root, launcher, running=True) == birth
            print(f'{source["impl"]} epoch={epoch} offline window={elapsed:.3f}s discarded retries={len(drops)}', flush=True)
    if dual == "journal-first":
        if not delayed:
            journal.refuse(plan, offline=True)
        journal.restore(saved)
        if not delayed:
            journal.refuse(plan, offline=False)
        assert journal.snapshot() == saved and not replacement.exists()
    start()
    assert sql(state) == before
    successor = Supervisor()
    recovery = Supervisor(RECOVER_OWNER=owner, RECOVER_EPOCH=number)
    successor.expect('denied', 'acquire')
    recovery.expect('denied', 'recover')
    assert sql(state) == before and not replacement.exists()
    assert sql('SELECT count(*) FROM eval_releases') == str(epoch - 1)
    if delayed:
        if dual == 'claims-first':
            journal.restore(saved)
        pending = f"owner='{owner}' AND epoch={epoch} AND child_pending AND child_pid={pid}"
        if flight:
            assert source_state(pid, root, launcher, running=True) == birth
            recovery.expect('denied', 'recover')
            successor.expect('denied', 'acquire')
            assert journal.snapshot() == saved
            check_intent(source, key, False)
            (root / ('retry-permit' if lost else 'reply')).touch(exist_ok=False)
            wait(root / 'pause.request', launcher)
            assert source_state(pid, root, launcher) == birth
            check_intent(source, key, True)
            if lost:
                assert not (root / 'reply').exists() and not (root / 'committed').exists()
                retries = list(root.glob('retry-[0-9]*'))
                assert all(path.read_text() == key for path in retries)
                if window:
                    attempts = list(root.glob('attempt-retry-*'))
                    assert len(attempts) == len(list(root.glob('discarded-retry-*')))
                    for path in attempts:
                        assert path.read_text() == key == (root / path.name.replace('attempt-', 'discarded-')).read_text()
                assert source['impl'] == 'rust' or retries
                print(f"{source['impl']} epoch={epoch} discarded original success, exact retries={len(retries)}", flush=True)
            saved = journal.snapshot()
        for _ in range(2):
            assert source_state(pid, root, launcher) == birth
            assert sql(f'SELECT epoch FROM eval_admission WHERE {pending}') == number
            assert sql('SELECT count(*) FROM eval_ecs_claims') == '0'
            recovery.expect('denied', 'recover')
            successor.expect('denied', 'acquire')
            assert journal.snapshot() == saved
            time.sleep(0.25)
        assert source_state(pid, root, launcher) == birth
        print(f'{dual} epoch={epoch} live suspended PID={pid} blocked after restoration', flush=True)
        (root / 'allow.kill').touch(exist_ok=False)
        confirm_exit(pid, epoch, root, launcher)
        if flight:
            assert key.split()[0] in json.loads((root / 'requested.json').read_text())
            assert len(list(base.glob('dispatch-*'))) == 4 * epoch
            assert not (base / 'unexpected-flight').exists()
        recovery.expect('denied', 'recover')
        successor.expect('denied', 'acquire')
        assert not replacement.exists() and sql(state) == before
        resolve = f'resolve-reaped {owner} {epoch} {pid}'
        recovery.expect('denied', f'resolve-reaped {uuid.uuid4()} {epoch} {pid}')
        recovery.expect('denied', f'resolve-reaped {owner} {epoch + 1} {pid}')
        recovery.expect('denied', f'resolve-reaped {owner} {epoch} {pid + 1}')
        sql("INSERT INTO eval_ecs_claims VALUES ('fixture','canary','never-sent')")
        recovery.expect('denied', resolve)
        assert sql(f'SELECT epoch FROM eval_admission WHERE {pending}') == number
        assert sql("DELETE FROM eval_ecs_claims WHERE target='fixture' AND owner='canary' AND operation='never-sent' RETURNING target") == 'fixture'
        recovery.expect('ok', resolve)
        recovery.expect('denied', resolve)
        assert sql(state) == before and not replacement.exists()
        print(f'epoch={epoch} explicitly resolved reaped PID={pid}', flush=True)
    else:
        assert sql("DELETE FROM eval_ecs_claims WHERE target='fixture' AND owner='canary' AND operation='never-sent' RETURNING target") == 'fixture'
    successor.expect('denied', 'acquire')
    recovery.expect('ok', 'recover')
    successor.expect('ok', 'acquire')
    if delayed:
        recovery.expect('denied', resolve)
    after = sql(state)
    assert after.split('|')[0] != owner and int(after.split('|')[1]) == epoch + 1
    recovery.expect('already-released', 'recover')
    recovery.join()
    assert sql(state) == after and sql(f'SELECT owner FROM eval_releases WHERE epoch={epoch}') == owner
    if dual == "claims-first" and not delayed:
        journal.refuse(plan, offline=True)
        assert not replacement.exists()
        journal.restore(saved)
    if dual:
        assert journal.snapshot() == saved and not replacement.exists()
        print(f"{dual} epoch={epoch} both restored, batch guard still required", flush=True)
    (root / 'claims.recovered').touch(exist_ok=False)
    wait(root / 'claims.verified', launcher)
    successor.expect('ok', 'check')
    assert not replacement.exists() and sql(state) == after
    (root / 'claims.launch').touch(exist_ok=False)
    wait(replacement, launcher)
    print(f'epoch={epoch} source={pid} confirmed stopped, successor admitted', flush=True)
    return successor


sessions = []
with tempfile.TemporaryDirectory() as tmp:
    directory = Path(tmp)
    data = directory / 'data'
    sp.run(['initdb', '-U', 'postgres', '-A', 'trust', '-D', data], check=True)
    start()
    launcher = None
    try:
        sql('''CREATE TABLE eval_ecs_claims(target text PRIMARY KEY, owner text NOT NULL, operation text NOT NULL);
            CREATE TABLE eval_admission(singleton boolean PRIMARY KEY CHECK(singleton),epoch bigint NOT NULL,
                owner text,backend int,child_pending boolean NOT NULL DEFAULT false,child_pid bigint CHECK(child_pid IS NULL OR child_pending));
            INSERT INTO eval_admission(singleton,epoch) VALUES(true,0)''')
        current = Supervisor()
        current.expect('ok', 'acquire')
        launcher = sp.Popen(['../bin/canary-cluster', arm], env=dict(os.environ, GUARD=str(Path(__file__).resolve())))
        for epoch, root in enumerate([base, base / 'second'], 1):
            current = cutover(current, epoch, root, launcher)
        assert launcher.wait(timeout=150) == 0
        if flight:
            dispatches = [(base / f'dispatch-{i}').read_text().split() for i in range(1, 12)]
            assert len({pair for pair, _ in dispatches}) == len({req for _, req in dispatches}) == 11
            assert not (base / 'unexpected-flight').exists()
            print('11 unique targets and request IDs, no unadmitted work')
        current.expect('ok', 'release')
        current.join()
        assert sql('SELECT count(*),count(DISTINCT owner) FROM eval_releases') == '3|3'
        assert sql('SELECT epoch FROM eval_admission WHERE owner IS NULL AND backend IS NULL') == '3'
        print('three distinct releases, two fenced handoffs')
    finally:
        if launcher and launcher.poll() is None:
            launcher.wait(timeout=160)
        for proc in sessions:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
        sp.run(['pg_ctl', '-D', data, '-m', 'fast', '-w', 'stop'], check=False)
