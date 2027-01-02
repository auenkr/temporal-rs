"""One synthetic RPC per invocation, against an Actions-only disposable database."""
import os
import sys
import time

assert os.environ['GITHUB_ACTIONS'] == 'true'
engine, owner, mode, operation, *args = sys.argv[1:]
assert owner in ('go', 'rust') and mode in ('merge', 'purge')
config = dict(host='127.0.0.1', user='fixture', password='fixture')
if engine == 'postgres':
    import psycopg
    db = psycopg.connect(dbname='fixture', **config)
else:
    assert engine == 'mysql'
    import pymysql
    db = pymysql.connect(database='fixture', **config)
c = db.cursor()
# The comparisons run sequentially, with private tables for each scenario.
prefix = owner + '_' + mode + '_'

def sql(statement, values=()):
    c.execute(statement.replace('@', prefix), values)
    return c.fetchall() if c.description else ()

if operation == 'init':
    sql('CREATE TABLE @pending (id INT PRIMARY KEY)')
    sql('CREATE TABLE @effects (attempt INT, shard INT, blob_hex VARCHAR(8))')
    sql('CREATE TABLE @calls (kind VARCHAR(12), attempt INT, pid INT, stamp BIGINT, affected INT)')
    sql('INSERT INTO @pending VALUES (0),(1),(2),(3)')
elif operation == 'verify':
    assert sql('SELECT id FROM @pending')[0] == (3,)
    assert len(sql('SELECT id FROM @pending')) == 1
    calls = sql('SELECT kind,attempt,pid,stamp,affected FROM @calls ORDER BY stamp')
    expected = [('delete', 1, 3), ('delete', 2, 0), ('delete', 3, 0)]
    effects = sql('SELECT attempt,shard,blob_hex FROM @effects ORDER BY attempt,shard,blob_hex')
    if mode == 'merge':
        expected = [('read', 1, 3)] + [('add', i, 3) for i in range(1, 4)] + expected
        assert list(effects) == [(i, s, b) for i in range(1, 4) for s, b in [(1, '00ff'), (1, '02ff'), (2, '01ff')]], effects
    else:
        assert not effects
    assert [(k, a, n) for k, a, _, _, n in calls] == expected, calls
    assert len(set(row[2] for row in calls)) == len(calls)
    for k, a, pid, stamp, n in calls:
        print(mode, k, a, n)
        print(engine, owner, mode, k, a, pid, stamp, file=sys.stderr)
    for row in effects:
        print('effect', *row)
else:
    attempt, pid = map(int, args[:2])
    assert 1 <= attempt <= 3
    def record(count):
        sql('INSERT INTO @calls VALUES (%s,%s,%s,%s,%s)', (operation, attempt, pid, time.monotonic_ns(), count))
    if operation == 'read':
        assert mode == 'merge' and args[2:] == ['3', 'from', 'to', '3']
        rows = sql('SELECT id FROM @pending ORDER BY id LIMIT 3')
        record(len(rows))
        print(*(i for i, in rows))
    elif operation == 'add':
        assert mode == 'merge' and args[2] == 'from'
        shard = int(args[3])
        assert args[4:] == {1: ['3/1/00ff', '3/1/02ff'], 2: ['3/1/01ff']}[shard]
        assert not sql("SELECT * FROM @calls WHERE kind='delete'")
        for blob in args[4:]:
            sql('INSERT INTO @effects VALUES (%s,%s,%s)', (attempt, shard, blob.split('/')[-1]))
        count = len(sql('SELECT * FROM @effects WHERE attempt=%s', (attempt,)))
        if count == 3:
            record(count)
        print('lost' if count == 3 and attempt < 3 else 'ok')
    else:
        assert operation == 'delete' and args[2:] == ['3', 'from', 'to', '2']
        if mode == 'merge':
            assert len(sql("SELECT * FROM @calls WHERE kind='add' AND attempt=3")) == 1
        sql('DELETE FROM @pending WHERE id <= 2')
        deleted = c.rowcount
        record(deleted)
        print('lost' if attempt < 3 else deleted)
db.commit()
db.close()
