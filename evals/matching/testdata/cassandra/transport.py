import asyncio
import itertools
from pathlib import Path
import re
import ssl
import struct
import time


connections = itertools.count()
header = struct.Struct('>BBhBI')
marker = re.compile(rb'/\*probe:(go|rust):(plain|tls):(blocked|inherited|split|slow|late):([01])\*/')


def record(name, connection, event):
    with open(name, 'a') as output:
        print(connection, event, time.monotonic_ns(), file=output)


async def requests(client, database, connection, delays):
    stalled = False
    while True:
        raw = await client.readexactly(header.size)
        version, flags, stream, opcode, size = header.unpack(raw)
        prefix = await client.readexactly(min(size, 128))
        match = marker.match(prefix, 4) if opcode == 7 else None
        if match:
            name = '-'.join(part.decode() for part in match.groups())
            mode = match[3].decode()
            record(name, connection, 'start')
            if mode in ('blocked', 'inherited') and not stalled:
                stalled = True
                await asyncio.sleep(2.8 if mode == 'inherited' else 2.1)
            if mode == 'split':
                await asyncio.sleep(0.75)
        try:
            body = prefix + await client.readexactly(size - len(prefix))
        except (asyncio.IncompleteReadError, ConnectionError):
            if match:
                record(name, connection, 'partial')
            raise
        if match:
            if Path(name.rsplit('-', 1)[0] + '-returned').exists():
                record(name, connection, 'after-return')
            record(name, connection, 'complete')
            delays[stream] = (name, {'slow': 0.65, 'late': 1.8, 'split': 0.75}.get(mode, 0))
            length = int.from_bytes(body[:4], 'big')
            query = b'SELECT key FROM system.local'
            body = len(query).to_bytes(4, 'big') + query + body[4 + length:]
            raw = header.pack(version, flags, stream, opcode, len(body))
        database.write(raw + body)
        await database.drain()


async def responses(database, client, connection, delays):
    while True:
        raw = await database.readexactly(header.size)
        _, _, stream, _, size = header.unpack(raw)
        body = await database.readexactly(size)
        if stream in delays:
            name, delay = delays.pop(stream)
            await asyncio.sleep(delay)
            record(name, connection, 'response')
        client.write(raw + body)
        await client.drain()


async def accept(reader, writer):
    upstream, target = await asyncio.open_connection('127.0.0.1', 9042)
    connection = next(connections)
    delays = {}
    tasks = [asyncio.create_task(requests(reader, target, connection, delays)),
             asyncio.create_task(responses(upstream, writer, connection, delays))]
    await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    target.close()
    writer.close()


async def main():
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain('server.pem', 'server.key')
    context.load_verify_locations('ca.pem')
    context.verify_mode = ssl.CERT_REQUIRED
    plain = await asyncio.start_server(accept, '127.0.0.1', 9242)
    tls = await asyncio.start_server(accept, '127.0.0.1', 9342, ssl=context)
    Path('transport-ready').touch()
    await asyncio.gather(plain.serve_forever(), tls.serve_forever())


asyncio.run(main())
