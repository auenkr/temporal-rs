"""Relay the rolling SDK connections over an isolated Actions veth pair."""
import asyncio
import json
import os
import pathlib
import re
import sys

HOST = "192.0.2.1"
RELAY = "192.0.2.2"


async def pump(reader, writer, delay):
    while data := await reader.read(65536):
        if delay:
            await asyncio.sleep(0.005)
        writer.write(data)
        await writer.drain()


async def forward(reader, writer, through_namespace, delay):
    port = writer.get_extra_info("sockname")[1]
    target = (HOST, port + 10000) if through_namespace else ("127.0.0.1", port - 10000)
    tasks = []
    upstream = None
    try:
        other, upstream = await asyncio.open_connection(*target)
        tasks = [asyncio.create_task(pump(reader, upstream, delay)),
                 asyncio.create_task(pump(other, writer, delay))]
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    except OSError:
        # The primary Frontend intentionally disappears during the rollout.
        pass
    finally:
        for task in tasks:
            task.cancel()
        writer.close()
        if upstream:
            upstream.close()
        await asyncio.gather(*tasks, return_exceptions=True)


async def serve(namespace, delay):
    address = RELAY if namespace else HOST
    servers = []
    for port in (7233, 9233):
        async def accept(reader, writer):
            await forward(reader, writer, namespace, delay)
        servers.append(await asyncio.start_server(
            accept, address, port if namespace else port + 10000))
    print("ready", address, flush=True)
    await asyncio.gather(*(server.serve_forever() for server in servers))


def report(root):
    rows = json.loads((root / "ledger.json").read_text())
    assert len(rows) == 480
    for row in rows:
        for i in (1, 2):
            port = 9233 if row["Phase"][i] == 1 else 7233
            assert row["Remote"][i] == f"{RELAY}:{port}", row
            assert row["Local"][i].startswith(HOST + ":"), row
            assert row["LatencyUS"][i] >= 9000, row
    # Match launch slots away from both phase boundaries for all three RPCs.
    for phase, slots in enumerate((rows[:48], rows[104:288], rows[344:])):
        assert all(row["Phase"] == [phase] * 3 for row in slots)
        summarize(root, phase, slots)
    summarize(root, "all", rows)
    summarize(root, "matched-first", rows[72:296], (1,))
    if os.getenv("ROLLING_INTERRUPT") == "1":
        recovery(root, rows)


def recovery(root, rows):
    windows = re.findall(r"interruption phase=(\d+) begin=(\d+) restored=(\d+)",
                         (root / "test.log").read_text())
    assert len(windows) == 2
    total = sum(sum(row["Retried"]) for row in rows)
    inside = 0
    for expected, window in enumerate(windows, 1):
        phase, begin, restored = map(int, window)
        assert phase == expected and 600 <= restored - begin <= 1000
        for i, name in enumerate(("start", "signal", "replay")):
            group = [r for r in rows if begin <= r["SentMS"][i] < restored
                     and r["Phase"][i] == phase]
            retries = sum(r["Retried"][i] for r in group)
            inside += retries
            assert len(group) >= 3 and (i == 0 or retries > 0), (phase, name, group)
            acks = sorted(r["AckMS"][i] - restored for r in group)
            assert acks[0] >= -10, acks
            print(root, "recovery", phase, restored - begin, name, len(group),
                  "retries", retries, "first/last-ms", acks[0], acks[-1])
    print(root, "total retries", total, "outside", total - inside)


def summarize(root, phase, slots, indices=(0, 1, 2)):
    values = {}
    for i in indices:
        times = sorted(row["LatencyUS"][i] for row in slots)
        values[("start", "signal", "replay")[i]] = [
            times[(len(times)*q-1)//100] for q in (95, 99)]
    print(root, phase, len(slots), "p95/p99 us", values)


if sys.argv[1] == "report":
    report(pathlib.Path(sys.argv[2]))
else:
    asyncio.run(serve(sys.argv[1] == "namespace", sys.argv[2] == "sleep"))
