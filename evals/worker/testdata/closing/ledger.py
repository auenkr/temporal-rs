"""Disposable one-job crash probe. The history table models a durable first-writer receipt."""
import itertools
import os
import sqlite3
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path


# Put the disappearing target first on page two, as in the saved-query fixture.
ORDER = [0, 1, 10, *range(2, 10)]
COMMANDS = {
    'go': [os.environ['GO_PROBE'], '-test.run=^TestClosingTargetReplay$', '-test.v'],
    'rust': [os.environ['RUST_PROBE'], '--ignored', '--nocapture', '--exact',
             'batcher::tests::ledger_pending_targets'],
}


def target(n):
    return f'w{n}', f'r{n}', str(uuid.uuid5(uuid.UUID(int=0), f'job:cancel:w{n}:r{n}'))


def initialize(db):
    db.executescript('''
        CREATE TABLE manifest(seq INTEGER PRIMARY KEY, workflow TEXT, run TEXT, request TEXT UNIQUE,
                              done INTEGER DEFAULT 0, UNIQUE(workflow,run));
        CREATE TABLE history(workflow TEXT, run TEXT, winner TEXT, PRIMARY KEY(workflow,run));
        CREATE TABLE calls(owner TEXT, workflow TEXT, run TEXT, request TEXT);
    ''')
    with db:
        db.executemany('INSERT INTO manifest(seq,workflow,run,request) VALUES (?,?,?,?)',
                       [(i, *target(n)) for i, n in enumerate(ORDER)])


def attempt(path, owner, window):
    db = sqlite3.connect(path)
    pending = db.execute('SELECT workflow,run,request FROM manifest WHERE done=0 ORDER BY seq').fetchall()
    if not pending:
        return
    numbers = ' '.join(w[1:] for w, _, _ in pending)
    with subprocess.Popen(COMMANDS[owner], env=dict(os.environ, EVAL_BATCH_PENDING=numbers),
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as worker:
        def crash():
            worker.kill()
            worker.wait()
            os._exit(77)  # Drop the coordinator too, including any uncommitted receipt.

        seen = []
        for line in worker.stdout:
            if not line.startswith('ledger w'):
                continue
            call = tuple(line.split('ledger ', 1)[1].split())
            if call != pending[len(seen)]:
                worker.kill()
                raise RuntimeError((owner, call, pending))
            seen.append(call)
            w, r, key = call
            with db:
                db.execute('INSERT INTO calls VALUES (?,?,?,?)', (owner, *call))
            if w == 'w10' and window == 'before-effect':
                crash()
            # The simulated service commits separately from the Worker's accounting.
            with db:
                db.execute('INSERT OR IGNORE INTO history VALUES (?,?,?)', call)
            if w == 'w10' and window in ('lost-reply', 'unknown', 'unrelated'):
                crash()
            worker.stdin.write('ok\n')
            worker.stdin.flush()
            if w == 'w10' and window == 'after-reply':
                crash()
            winner, = db.execute('SELECT winner FROM history WHERE workflow=? AND run=?', (w, r)).fetchone()
            if winner == key:
                db.execute('UPDATE manifest SET done=1 WHERE workflow=? AND run=? AND request=?', call)
            if w == 'w10' and window == 'uncommitted':
                crash()
            db.commit()
            if (w == 'w10' and window == 'committed') or (w == 'w9' and window == 'last'):
                crash()
        if worker.wait() or seen != pending:
            raise RuntimeError((owner, seen, pending))
    db.close()


def check(path, first, second, window):
    db = sqlite3.connect(path)
    initialize(db)
    if window == 'unrelated':
        with db:
            db.execute("INSERT INTO history VALUES ('w10','r10','another-client')")
    result = subprocess.run([sys.executable, __file__, path, first, window], timeout=60)
    assert result.returncode == 77, result
    saved = db.execute('SELECT sum(done) FROM manifest').fetchone()[0]
    assert saved == {'committed': 3, 'last': 11}.get(window, 2), saved
    if window == 'unknown':
        with db:
            db.execute("UPDATE history SET winner=NULL WHERE workflow='w10'")
    # A closed run no longer matches visibility. Recovery uses only the saved manifest.
    if window in ('lost-reply', 'unrelated', 'unknown'):
        assert db.execute('SELECT count(*) FROM history').fetchone()[0] == 3
        eligible = db.execute('SELECT count(*) FROM manifest LEFT JOIN history USING(workflow,run) '
                              'WHERE history.workflow IS NULL').fetchone()[0]
        assert eligible == 8 and saved + eligible == 10
    attempt(path, second, 'finish')
    negative = window in ('unrelated', 'unknown')
    done = db.execute('SELECT sum(done) FROM manifest').fetchone()[0]
    assert done == (10 if negative else 11), (window, done)
    assert db.execute('SELECT count(*) FROM history').fetchone()[0] == 11
    assert db.execute('SELECT count(*) FROM manifest JOIN history USING(workflow,run) '
                      'WHERE request=winner').fetchone()[0] == done
    calls = db.execute('SELECT count(*) FROM calls').fetchone()[0]
    assert calls == (11 if window in ('committed', 'last') else 12), calls
    if not negative:
        attempt(path, first, 'finish')
        assert db.execute('SELECT count(*) FROM calls').fetchone()[0] == calls
    db.close()
    print(first, second, window, 'saved', saved, 'attributed', done, 'calls', calls, flush=True)


if __name__ == '__main__':
    if len(sys.argv) > 1:
        attempt(*sys.argv[1:])
    else:
        assert __debug__
        for pair in itertools.product(COMMANDS, repeat=2):
            for window in ('before-effect', 'lost-reply', 'after-reply', 'uncommitted',
                           'committed', 'last', 'unrelated', 'unknown'):
                with tempfile.TemporaryDirectory() as tmp:
                    check(str(Path(tmp) / 'ledger.db'), *pair, window)
