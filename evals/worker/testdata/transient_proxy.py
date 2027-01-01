"""Runner-only PostgreSQL relay. Drop an insert acknowledgement or interrupt an update."""
import asyncio
import json
import os
from pathlib import Path
import subprocess

assert os.environ['GITHUB_ACTIONS'] == 'true' and os.environ['SQL_HOST'] == '127.0.0.1'
root = Path(os.environ['RESULTS'])
phase = os.environ['OUTAGE']
extended = os.environ.get('RECOVERY') == 'activity'
cut = False
refused = 0


def sql(query, database='journal_test'):
    return subprocess.check_output(['psql', '-XAt', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1',
                                    '-U', 'temporal', '-d', database, '-c', query], text=True).strip()


async def interrupt(client):
    target = sql('SELECT target FROM batch_journal.intent WHERE NOT confirmed')
    assert len(target) == 36 and sql('SELECT count(*) FROM batch_journal.intent WHERE confirmed') == '10'
    sql('ALTER DATABASE journal_test ALLOW_CONNECTIONS false', 'temporal')
    try:
        sql("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='journal_test'", 'temporal')
        client.close()
        if phase == 'competitor':
            path = root / 'gggr' / 'outage-target'
            path.with_suffix('.tmp').write_text(target)
            path.with_suffix('.tmp').rename(path)
            while not (path.parent / 'outage-winner').exists():
                await asyncio.sleep(.05)
        if extended:
            while not (root / 'gggr' / 'retry-3.json').exists():
                await asyncio.sleep(.05)
        while not refused:
            await asyncio.sleep(.05)
    finally:
        sql('ALTER DATABASE journal_test ALLOW_CONNECTIONS true', 'temporal')
    assert sql('SELECT target FROM batch_journal.intent WHERE NOT confirmed') == target
    (root / 'restored.json').write_text(json.dumps(dict(phase=phase, target=target, refused=refused)))


async def forward(reader, server):
    while data := await reader.read(65536):
        server.write(data)
        await server.drain()
    server.close()


async def relay(reader, client):
    global cut, refused
    backend, server = await asyncio.open_connection('127.0.0.1', 5432)
    upload = asyncio.create_task(forward(reader, server))
    holding = False
    try:
        while True:
            header = await backend.readexactly(5)
            body = await backend.readexactly(int.from_bytes(header[1:], 'big') - 4)
            kind = header[:1]
            if kind == b'E' and b'not currently accepting connections' in body:
                # Keep the transport down until PostgreSQL accepts connections again.
                refused += 1
                return
            if not cut and kind == b'N' and b'journal-cut' in body:
                cut = True
                holding = True
            # ReadyForQuery proves the implicit INSERT transaction finished. For
            # UPDATE the warning arrives while the BEFORE trigger is sleeping.
            if holding:
                if phase == 'outcome' or kind == b'Z':
                    await asyncio.wait_for(interrupt(client), timeout=180 if extended else 20)
                    return
                continue
            client.write(header + body)
            await client.drain()
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    finally:
        upload.cancel()
        server.close()
        client.close()


async def main():
    event = 'UPDATE' if phase == 'outcome' else 'INSERT'
    pause = 'PERFORM pg_sleep(60);' if phase == 'outcome' else ''
    sql(f"""CREATE SEQUENCE journal_calls;
        CREATE FUNCTION interrupt_last() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF nextval('journal_calls') = 11 THEN
            RAISE WARNING 'journal-cut';
            {pause}
          END IF;
          RETURN NEW;
        END $$;
        CREATE TRIGGER interrupt_last BEFORE {event} ON batch_journal.intent
        FOR EACH ROW EXECUTE FUNCTION interrupt_last();""")
    async with await asyncio.start_server(relay, '127.0.0.1', 55432) as server:
        (root / 'relay-ready').touch()
        await server.serve_forever()


asyncio.run(main())
