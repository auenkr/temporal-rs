import asyncio
import pathlib
import socket


async def relay(reader, writer, outbound):
    try:
        while chunk := await reader.read(16384):
            if outbound and len(chunk) >= 8192 and pathlib.Path('armed').exists():
                pathlib.Path('stalled').touch()
                await asyncio.sleep(12)
                return
            writer.write(chunk)
            await writer.drain()
    finally:
        writer.close()


async def accept(reader, writer):
    port = writer.get_extra_info('sockname')[1]
    writer.get_extra_info('socket').setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
    upstream, target = await asyncio.open_connection('127.0.0.1', port - 200)
    await asyncio.gather(relay(reader, target, True), relay(upstream, writer, False), return_exceptions=True)


async def main():
    servers = [await asyncio.start_server(accept, '127.0.0.1', port) for port in (9242, 9342)]
    pathlib.Path('stall-ready').touch()
    await asyncio.gather(*(server.serve_forever() for server in servers))


asyncio.run(main())
