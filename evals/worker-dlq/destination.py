"""One synthetic RPC per invocation, against an Actions-only disposable database."""
import json
import os
from pathlib import Path
import sys
import time

assert os.environ['GITHUB_ACTIONS'] == 'true'
engine, owner, mode, operation, *args = sys.argv[1:]
assert owner in ('go', 'rust', 'gr', 'rg', 'sgr', 'srg') and mode in ('merge', 'purge')
handoff = owner in ('gr', 'rg')
persisted = owner in ('sgr', 'srg')
two_pages = (handoff or persisted) and mode == 'merge'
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

if persisted and operation != 'init':
    seed_path = Path(os.environ['QUEUE_RESULTS']) / f'evals-dlq-{engine}-{owner[1:]}-{mode}-seed.json'
    seed = json.loads(seed_path.read_text())
    def ids(name):
        return [row[0] for row in sql('SELECT message_id FROM queue_messages WHERE queue_name=%s ORDER BY message_id', (seed[name],))]
    assert ids('sibling') == [0, 1]

if operation == 'init':
    if persisted:
        if owner == 'sgr' and mode == 'merge':
            # Use the exact QueueV2 tables from the pinned Temporal schema.
            version = 'postgresql/v12' if engine == 'postgres' else 'mysql/v8'
            schema = (Path(os.environ['GITHUB_WORKSPACE']) / 'go/schema' / version / 'temporal/schema.sql').read_text()
            for table in ('queues', 'queue_messages'):
                start = schema.index(f'CREATE TABLE {table} (')
                c.execute(schema[start:schema.index(';', start)])
    else:
        sql('CREATE TABLE @pending (id INT PRIMARY KEY)')
        sql('INSERT INTO @pending VALUES (0),(1),(2),(3)')
        if two_pages:
            sql('INSERT INTO @pending VALUES (4)')
    sql('CREATE TABLE @effects (attempt INT, shard INT, blob_hex VARCHAR(8))')
    sql('CREATE TABLE @calls (kind VARCHAR(12), attempt INT, pid INT, stamp BIGINT, affected INT)')
    if handoff:
        sql('CREATE TABLE @journal (seq INT PRIMARY KEY, driver VARCHAR(4), pid INT, due BIGINT, checkpoint TEXT)')
elif operation == 'drive':
    from handoff import drive
    drive(engine, owner, mode, sql, db)
elif operation == 'verify':
    remaining = ids('name') if persisted else [row[0] for row in sql('SELECT id FROM @pending')]
    assert remaining == [4 if two_pages else 3]
    calls = sql('SELECT kind,attempt,pid,stamp,affected FROM @calls ORDER BY stamp')
    expected = [('delete', 1, 3), ('delete', 2, 0), ('delete', 3, 0)]
    effects = sql('SELECT attempt,shard,blob_hex FROM @effects ORDER BY attempt,shard,blob_hex')
    if mode == 'merge':
        expected = [('read', 1, 3)] + [('add', i, 3) for i in range(1, 4)] + expected
        writes = [(i, s, b) for i in range(1, 4) for s, b in [(1, '00ff'), (1, '02ff'), (2, '01ff')]]
        if two_pages:
            expected.extend([('read', 1, 2), ('add', 1, 1), ('delete', 1, 1)])
            writes.append((1, 2, '03ff'))
        assert list(effects) == sorted(writes), effects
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
    if persisted and operation in ('read', 'delete'):
        # History has already committed. Observe the real rows independently
        # before dropping a reply, without mutating the Temporal tables here.
        affected, = map(int, args[2:])
        deletes = len(sql("SELECT * FROM @calls WHERE kind='delete'"))
        if operation == 'read':
            assert mode == 'merge' and deletes in (0, 3)
            assert ids('name') == ([3, 4] if deletes else [0, 1, 2, 3, 4])
            assert affected == (2 if deletes else 3)
        else:
            assert ids('name') == ([4] if deletes == 3 else [3, 4] if two_pages else [3])
            assert affected == [3, 0, 0, 1][deletes]
            if two_pages:
                assert len(sql('SELECT * FROM @effects')) == (10 if deletes == 3 else 9)
        record(affected)
        print('lost' if operation == 'delete' and deletes < 2 else 'ok')
    elif operation == 'read':
        assert mode == 'merge' and args[2:6] == ['3', 'from', 'to', '3']
        rows = sql('SELECT id FROM @pending ORDER BY id LIMIT 3')
        assert args[6:] == (['00ff80'] if two_pages and rows[0][0] == 3 else [''])
        record(len(rows))
        print(*(i for i, in rows))
    elif operation == 'add':
        assert mode == 'merge' and args[2] == (f'from-{owner}-{mode}' if persisted else 'from')
        if persisted:
            # Compare complete serialized tasks before normalizing to the
            # compact IDs used by the separate synthetic transcript control.
            for i in range(4, len(args)):
                category, encoding, blob = args[i].split('/')
                message_id = seed['blobs'].index(blob)
                assert message_id in ids('name')
                args[i] = f'{category}/{encoding}/{message_id:02x}ff'
        shard = int(args[3])
        if two_pages and args[4:] == ['3/1/03ff']:
            assert shard == 2 and attempt == 1
            assert len(sql("SELECT * FROM @calls WHERE kind='delete'")) == 3
            sql("INSERT INTO @effects VALUES (1,2,'03ff')")
            record(1)
            db.commit()
            db.close()
            print('ok')
            sys.exit(0)
        assert args[4:] == {1: ['3/1/00ff', '3/1/02ff'], 2: ['3/1/01ff']}[shard]
        assert not sql("SELECT * FROM @calls WHERE kind='delete'")
        for blob in args[4:]:
            sql('INSERT INTO @effects VALUES (%s,%s,%s)', (attempt, shard, blob.split('/')[-1]))
        count = len(sql('SELECT * FROM @effects WHERE attempt=%s', (attempt,)))
        if count == 3:
            record(count)
        print('lost' if count == 3 and attempt < 3 else 'ok')
    else:
        last = two_pages and len(sql("SELECT * FROM @calls WHERE kind='delete'")) == 3
        assert operation == 'delete' and args[2:] == ['3', 'from', 'to', '3' if last else '2']
        if mode == 'merge':
            assert len(sql("SELECT * FROM @calls WHERE kind='add' AND attempt=3")) == 1
        if last:
            assert sql("SELECT * FROM @effects WHERE blob_hex='03ff'")
        sql('DELETE FROM @pending WHERE id <= %s', (3 if last else 2,))
        deleted = c.rowcount
        record(deleted)
        print('lost' if not last and attempt < 3 else deleted)
db.commit()
db.close()
