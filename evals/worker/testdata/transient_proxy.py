"""Runner-only PostgreSQL relay. Drop an insert acknowledgement or interrupt an update."""
import asyncio
import json
import os
from pathlib import Path
import subprocess

assert os.environ['GITHUB_ACTIONS'] == 'true' and os.environ['SQL_HOST'] == '127.0.0.1'
root = Path(os.environ['RESULTS'])
phase = os.environ['OUTAGE']
page = os.environ.get('RECOVERY') == 'page'
extended = page or os.environ.get('RECOVERY') == 'activity'
before = phase.startswith('before')
cut = False
refused = 0


def sql(query, database='journal_test'):
    return subprocess.check_output(['psql', '-XAt', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1',
                                    '-U', 'temporal', '-d', database, '-c', query], text=True).strip()


async def interrupt(client, marker):
    if page:
        target = marker.split(b'journal-cut ')[1][:36].decode()
        saved = sql('SELECT count(*) FROM batch_journal.selection')
        assert saved == ('2' if before else '3')
        assert sql('SELECT count(*) FROM batch_journal.intent') == '4'
        assert sql('SELECT count(*) FROM batch_journal.intent WHERE confirmed') == '4'
        print('interrupted page 2, committed pages', saved, 'confirmed prefix 4', target)
    else:
        target = sql('SELECT target FROM batch_journal.intent WHERE NOT confirmed')
        assert len(target) == 36 and sql('SELECT count(*) FROM batch_journal.intent WHERE confirmed') == '10'
    sql('ALTER DATABASE journal_test ALLOW_CONNECTIONS false', 'temporal')
    try:
        sql("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='journal_test'", 'temporal')
        client.close()
        if phase.endswith('competitor'):
            path = root / 'gggr' / 'outage-target'
            path.with_suffix('.tmp').write_text(target)
            path.with_suffix('.tmp').rename(path)
            while not (path.parent / 'outage-winner').exists():
                await asyncio.sleep(.05)
        if os.environ.get("CHECKPOINT_BYTES") == "1048577":
            return
        if extended:
            while not (root / 'gggr' / 'retry-3.json').exists():
                await asyncio.sleep(.05)
        while not refused:
            await asyncio.sleep(.05)
    finally:
        sql('ALTER DATABASE journal_test ALLOW_CONNECTIONS true', 'temporal')
    if page:
        assert sql('SELECT count(*) FROM batch_journal.selection') == saved
    else:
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
                marker = body
            # ReadyForQuery proves the implicit INSERT transaction finished. For
            # UPDATE the warning arrives while the BEFORE trigger is sleeping.
            if holding:
                if before or phase == 'outcome' or kind == b'Z':
                    await asyncio.wait_for(interrupt(client, marker), timeout=180 if extended else 20)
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
    pause = 'PERFORM pg_sleep(60);' if before or phase == 'outcome' else ''
    table = 'selection' if page else 'intent'
    warning = "'journal-cut %', NEW.members::json->0->>1" if page else "'journal-cut'"
    sql(f"""CREATE SEQUENCE journal_calls;
        CREATE FUNCTION interrupt_last() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF nextval('journal_calls') = {3 if page else 11} THEN
            RAISE WARNING {warning};
            {pause}
          END IF;
          RETURN NEW;
        END $$;
        CREATE TRIGGER interrupt_last BEFORE {event} ON batch_journal.{table}
        FOR EACH ROW EXECUTE FUNCTION interrupt_last();""")
    async with await asyncio.start_server(relay, '127.0.0.1', 55432) as server:
        (root / 'relay-ready').touch()
        await server.serve_forever()


asyncio.run(main())
