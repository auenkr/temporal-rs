"""Disposable two-cutover canary. The launcher remains the sole process owner."""
import json
import os
from pathlib import Path
import subprocess as sp
import sys
import tempfile
import time

if not __debug__ or os.getenv('GITHUB_ACTIONS') != 'true' or os.getenv('SQL_HOST') != '127.0.0.1':
    raise SystemExit('requires isolated Actions fixture')

arm = os.environ['ARM']
assert arm in ('gggg', 'gggr') and os.environ['MEMBERSHIP_CHANGE'] == 'stable'
base = Path(os.environ['RESULTS']) / arm
probe = os.environ['CLAIMS_PROBE']
dual = os.getenv("RESTORE_ORDER")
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


def cutover(current, epoch, root, launcher):
    wait(root / 'claims.request', launcher)
    source = json.loads((base / ('before.json' if epoch == 1 else 'replacement.json')).read_text())['worker']
    pid = json.loads((root / 'reaped.json').read_text())
    assert pid == source['pid'] and not Path(f'/proc/{pid}').exists()
    point = json.loads((root / 'stopped.json').read_text())
    assert point['Visible'] == point['SuccessCount'] == 4 * epoch
    replacement = root / 'replacement.json'
    state = 'SELECT owner,epoch,backend FROM eval_admission'
    before = sql(state)
    owner, number, _ = before.split('|')
    assert int(number) == epoch and not replacement.exists()
    # A synthetic reservation has no provider request. Only its creator can
    # prove this and resolve it, after the old supervisor and Worker are joined.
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
    if dual == "journal-first":
        journal.refuse(plan, offline=True)
        journal.restore(saved)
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
    assert sql("DELETE FROM eval_ecs_claims WHERE target='fixture' AND owner='canary' AND operation='never-sent' RETURNING target") == 'fixture'
    successor.expect('denied', 'acquire')
    recovery.expect('ok', 'recover')
    successor.expect('ok', 'acquire')
    after = sql(state)
    assert after.split('|')[0] != owner and int(after.split('|')[1]) == epoch + 1
    recovery.expect('already-released', 'recover')
    recovery.join()
    assert sql(state) == after and sql(f'SELECT owner FROM eval_releases WHERE epoch={epoch}') == owner
    if dual == "claims-first":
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
