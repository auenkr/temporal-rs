"""Sequential driver supervisor. The durable transcript is the only replay input."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time


def drive(engine, owner, mode, sql, db):
    assert owner in ('gr', 'rg')
    commands = {
        'g': [os.environ['RUNNER_TEMP'] + '/dlq.test', '-test.run=^TestDLQReplacement$'],
        'r': [Path(os.environ['QUEUE_RESULTS'], 'rust-driver').read_text(), '--exact',
              'dlq::tests::comparison::replacement::sql_replacement'],
    }
    # Expected operation, attempt and delay *before the next attempt*.
    delete = [('delete', 1, 100), ('delete', 2, 200), ('delete', 3, 0)]
    expected = delete
    if mode == 'merge':
        expected = [('read', 1, 0), ('add', 1, 100), ('add', 2, 120), ('add', 3, 0)] + delete
        expected += [('read', 1, 0), ('add', 1, 0), ('delete', 1, 0)]
    for seq in range(len(expected) + 1):
        rows = sql('SELECT pid,due,checkpoint FROM @journal ORDER BY seq')
        db.commit()
        assert len(rows) == seq
        prior = [json.loads(row[2]) for row in rows]
        due = rows[-1][1] if rows else 0
        time.sleep(max(0, due - time.monotonic_ns()) / 1e9)
        assert time.monotonic_ns() >= due
        driver = owner[seq % 2]
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory, 'checkpoint')
            env = dict(os.environ, DLQ_ENGINE=engine, DLQ_OWNER=owner, DLQ_CASE=mode,
                       DLQ_HISTORY=json.dumps(prior), DLQ_CHECKPOINT=str(output))
            with subprocess.Popen(commands[driver], env=env) as process:
                try:
                    status = process.wait(timeout=45)
                except subprocess.TimeoutExpired:
                    process.kill()
                    raise
                assert status == 0
            assert process.pid not in [row[0] for row in rows]
            result = json.loads(output.read_text())
        op, attempt, delay, payload, last, count, done = result
        if prior:
            prev_op, prev_attempt, prev_delay, _, prev_last, prev_count, prev_done = prior[-1]
            if prev_delay:
                assert (op, attempt) == (prev_op, prev_attempt + 1)
            if op != 'delete' or delay:
                assert (last, count) == (prev_last, prev_count)
            assert prev_done == (op == 'replay')
        if seq < len(expected):
            assert (op, attempt, delay) == expected[seq], result
            assert (payload == 'lost') == bool(delay)
            assert done == (seq == len(expected) - 1)
        else:
            assert op == 'replay' and done
        want = (0, 0)
        if mode == 'merge' and seq >= 6:
            want = (2, 3)
        if done:
            want = (3, 4) if mode == 'merge' else (2, 0)
        assert (last, count) == want, result
        assert len(sql('SELECT * FROM @calls')) == min(seq + 1, len(expected))
        deadline = time.monotonic_ns() + delay * 1_000_000
        sql('INSERT INTO @journal VALUES (%s,%s,%s,%s,%s)',
            (seq, driver, process.pid, deadline, json.dumps(result)))
        db.commit()
        print(engine, owner, mode, seq, driver, process.pid, op, attempt, delay, last, count, done, flush=True)
