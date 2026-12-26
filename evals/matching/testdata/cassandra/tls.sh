set -euo pipefail
cd "$TLS_DIR"
umask 077
for root in ca unrelated; do
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=$root" -keyout "$root.key" -out "$root.pem"
done
for peer in server client; do
  openssl req -new -newkey rsa:2048 -nodes -subj "/CN=$peer" -keyout "$peer.key" -out "$peer.csr"
  openssl x509 -req -in "$peer.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -days 1 -out "$peer.pem" \
    -extfile <(printf 'subjectAltName=DNS:cassandra.test,IP:127.0.0.1\nextendedKeyUsage=%sAuth\n' "$peer")
done
exec python3 - <<'PY'
import asyncio, ssl

async def relay(reader, writer):
    try:
        while chunk := await reader.read(65536):
            writer.write(chunk)
            await writer.drain()
    finally:
        writer.close()

async def accept(reader, writer):
    upstream, target = await asyncio.open_connection('127.0.0.1', 9042)
    await asyncio.gather(relay(reader, target), relay(upstream, writer), return_exceptions=True)

async def main():
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain('server.pem', 'server.key')
    context.load_verify_locations('ca.pem')
    context.verify_mode = ssl.CERT_REQUIRED
    server = await asyncio.start_server(accept, '127.0.0.1', 9142, ssl=context)
    open('ready', 'w').close()
    await server.serve_forever()

asyncio.run(main())
PY
